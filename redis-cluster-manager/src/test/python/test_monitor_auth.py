"""Run with python3 -m unittest discover -s src/test/python -v (run ./assembly.sh first)."""
import os
from pathlib import Path
import socket
import shutil
import subprocess
import tempfile
import unittest


class MonitorAuthTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.temp = tempfile.TemporaryDirectory()
        cls.addClassCleanup(cls.temp.cleanup)
        classes = Path(cls.temp.name)
        root = Path(__file__).resolve().parents[3]
        java_home = os.environ.get('JAVA_HOME')
        cls.java = str(Path(java_home) / 'bin/java') if java_home else 'java'
        artifact = os.environ.get('MONITOR_TEST_JAR',
                                  str(root / 'target/redis-cluster-manager-jar-with-dependencies.jar'))
        if not Path(artifact).is_file():
            raise RuntimeError('Build the jar first with ./assembly.sh')
        cls.config = classes / 'conf.properties'
        isolated_jar = classes / 'monitor.jar'
        shutil.copy2(artifact, isolated_jar)
        cls.classpath = os.pathsep.join([str(classes), str(isolated_jar)])

    def setUp(self):
        self.config.unlink(missing_ok=True)

    def start_monitor(self, port, args, connection_args=None):
        if connection_args is None:
            connection_args = ['host=127.0.0.1', 'port=' + str(port)]
        connection_args = [arg.format(port=port) for arg in connection_args]
        process = subprocess.Popen([self.java, '-cp', self.classpath,
                                    'tech.huit.redis.util.MonitorUtil', 'monitorTime=1'] + connection_args + args,
                                   stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
        self.addCleanup(self.stop_process, process)
        return process

    @staticmethod
    def stop_process(process):
        if process.poll() is None:
            process.kill()
        process.communicate()

    def read_command(self, stream):
        line = stream.readline()
        self.assertTrue(line.startswith(b'*'), 'Expected a Redis command, got ' + repr(line))
        result = []
        for _ in range(int(line[1:])):
            length = stream.readline()
            self.assertTrue(length.startswith(b'$'))
            result.append(stream.read(int(length[1:])).decode('utf-8'))
            self.assertEqual(b'\r\n', stream.read(2))
        return result

    def check_monitor(self, args, expected_auth=None, reject=False, config_text=None, connection_args=None):
        with socket.socket() as server:
            server.bind(('127.0.0.1', 0))
            server.listen(1)
            server.settimeout(4)
            port = server.getsockname()[1]
            if config_text is not None:
                self.config.write_text(config_text.format(port=port))
            process = self.start_monitor(port, args, connection_args)
            try:
                connection, _ = server.accept()
            except socket.timeout:
                output = process.communicate(timeout=2)[0].decode('utf-8')
                self.fail('Monitor did not connect: ' + output)
            with connection, connection.makefile('rb') as stream:
                connection.settimeout(4)
                if expected_auth is not None:
                    self.assertEqual(expected_auth, self.read_command(stream))
                    if reject:
                        connection.sendall(b'-WRONGPASS invalid credentials\r\n')
                        try:
                            self.assertEqual(b'', stream.readline(), 'Must close without sending MONITOR')
                        except ConnectionResetError:
                            pass  # Jedis closes failed connections with SO_LINGER=0.
                    else:
                        connection.sendall(b'+OK\r\n')
                if not reject:
                    self.assertEqual(['MONITOR'], self.read_command(stream))
                    connection.sendall(b'+OK\r\n+1700000000.0 [0 127.0.0.1:12345] "PING"\r\n')
                output = process.communicate(timeout=4)[0].decode('utf-8')
            if reject:
                self.assertNotEqual(0, process.returncode, output)
                self.assertIn('WRONGPASS', output)
                self.assertNotIn('useTime:', output)
            else:
                self.assertEqual(0, process.returncode, output)
                self.assertIn('PING->1', output)
                self.assertNotIn('Exception', output)
            if expected_auth is not None and expected_auth[-1]:
                self.assertNotIn(expected_auth[-1], output)

    def test_explicit_parameters_ignore_invalid_config(self):
        self.check_monitor([], config_text='REDIS_HOST=invalid.example\nREDIS_PORT=not-a-number\n')

    def test_missing_parameters_fall_back_to_config(self):
        self.check_monitor([], config_text='REDIS_HOST=127.0.0.1\nREDIS_PORT={port}\n', connection_args=[])

    def test_explicit_host_overrides_config(self):
        self.check_monitor([], config_text='REDIS_HOST=invalid.example\nREDIS_PORT={port}\n',
                           connection_args=['host=127.0.0.1'])

    def test_explicit_port_overrides_invalid_config_port(self):
        self.check_monitor([], config_text='REDIS_HOST=127.0.0.1\nREDIS_PORT=not-a-number\n',
                           connection_args=['port={port}'])

    def test_acl_auth_before_monitor_preserves_equals_and_unicode(self):
        self.check_monitor(['username=监控员', 'password=s=e=cret 密码'],
                           ['AUTH', '监控员', 's=e=cret 密码'])

    def test_password_only_auth(self):
        self.check_monitor(['password=legacy-secret'], ['AUTH', 'legacy-secret'])

    def test_no_credentials(self):
        self.check_monitor([])

    def test_empty_username_uses_password_only(self):
        self.check_monitor(['username=', 'password=legacy-secret'], ['AUTH', 'legacy-secret'])

    def test_explicit_empty_password(self):
        self.check_monitor(['username=monitor', 'password='], ['AUTH', 'monitor', ''])

    def test_invalid_credentials_stop_before_monitor(self):
        self.check_monitor(['username=monitor', 'password=wrong-secret'],
                           ['AUTH', 'monitor', 'wrong-secret'], reject=True)

    def test_username_requires_password(self):
        process = self.start_monitor(1, ['username=monitor'])
        output = process.communicate(timeout=4)[0].decode('utf-8')
        self.assertNotEqual(0, process.returncode, output)
        self.assertIn('IllegalArgumentException', output)

    def test_offline_mode_does_not_authenticate(self):
        log = Path(self.temp.name) / 'monitor=data.log'
        log.write_text('1700000000.0 [0 127.0.0.1:12345] "PING"\n')
        result = subprocess.run([self.java, '-cp', self.classpath, 'tech.huit.redis.util.MonitorUtil',
                                 'filePath=' + str(log), 'username=monitor', 'password=secret'],
                                stdout=subprocess.PIPE, stderr=subprocess.STDOUT, timeout=4)
        output = result.stdout.decode('utf-8')
        self.assertEqual(0, result.returncode, output)
        self.assertIn('PING->1', output)
        self.assertNotIn('secret', output)


if __name__ == '__main__':
    unittest.main()
