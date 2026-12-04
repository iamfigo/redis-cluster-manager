"""Exercise the actual export and node-analysis commands against a local RESP fixture."""
import json
import os
from pathlib import Path
import socketserver
import subprocess
import tempfile
import threading
import unittest


def resp(value):
    if isinstance(value, dict):
        return b'%' + str(len(value)).encode() + b'\r\n' + b''.join(resp(k) + resp(v) for k, v in value.items())
    if isinstance(value, list):
        return b'*' + str(len(value)).encode() + b'\r\n' + b''.join(map(resp, value))
    if isinstance(value, int):
        return b':' + str(value).encode() + b'\r\n'
    data = value.encode('utf-8')
    return b'$' + str(len(data)).encode() + b'\r\n' + data + b'\r\n'


class RedisFixture(socketserver.StreamRequestHandler):
    def handle(self):
        while True:
            try:
                line = self.rfile.readline()
            except ConnectionResetError:
                return
            if not line:
                return
            command = []
            for _ in range(int(line[1:])):
                size = int(self.rfile.readline()[1:])
                command.append(self.rfile.read(size).decode('utf-8'))
                self.rfile.read(2)
            self.server.commands.append(command)
            name = command[0].upper()
            if name == 'HELLO':
                reply = resp({'server': 'redis', 'version': '6.2.10', 'proto': 3, 'id': 1,
                              'mode': 'cluster', 'role': 'master', 'modules': []})
            elif name == 'CLUSTER' and command[1].upper() == 'SLOTS':
                reply = resp([[0, 16383, ['127.0.0.1', self.server.server_address[1], 'node-1']]])
            elif name == 'INFO':
                reply = resp('# Replication\r\nrole:master\r\n# Keyspace\r\ndb0:keys=5,expires=0\r\n')
            elif name == 'PING':
                reply = b'+PONG\r\n'
            elif name == 'CLIENT':
                reply = b'+OK\r\n'
            elif name == 'SCAN':
                reply = resp(['9', ['string:key', 'hash:key']] if command[1] == '0'
                             else ['0', ['list:key', 'set:key', 'zset:key']])
            elif name == 'TYPE':
                reply = b'+' + command[1].split(':')[0].encode() + b'\r\n'
            elif name == 'GET':
                reply = resp('hello "世界"\nnext')
            elif name == 'HSCAN':
                reply = resp(['0', ['field', 'value', '中文字段', '值']])
            elif name == 'SSCAN':
                reply = resp(['0', ['one', 'two']])
            elif name == 'ZSCAN':
                reply = resp(['0', ['first', '-2.5', 'second', '1.25']])
            elif name == 'LRANGE':
                reply = resp(['a', 'b', 'c'][int(command[2]):int(command[3]) + 1])
            elif name == 'DEBUG' and command[1] == 'OBJECT':
                reply = b'+Value at:0x01 refcount:1 encoding:raw serializedlength:12 lru:0\r\n'
            else:
                self.server.unexpected.append(command)
                reply = b'-ERR unsupported fixture command\r\n'
            self.wfile.write(reply)
            self.wfile.flush()


class DependencyUpgradeTest(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.directory = Path(self.temp.name)
        self.server = socketserver.ThreadingTCPServer(('127.0.0.1', 0), RedisFixture)
        self.server.daemon_threads = True
        self.server.commands = []
        self.server.unexpected = []
        self.addCleanup(self.server.server_close)
        self.addCleanup(self.server.shutdown)
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        port = self.server.server_address[1]
        (self.directory / 'conf.properties').write_text('REDIS_HOST=127.0.0.1\nREDIS_PORT=%s\n' % port)
        root = Path(__file__).resolve().parents[3]
        self.jar = os.environ.get('MONITOR_TEST_JAR',
                                  str(root / 'target/redis-cluster-manager-jar-with-dependencies.jar'))
        java_home = os.environ.get('JAVA_HOME')
        self.java = str(Path(java_home) / 'bin/java') if java_home else 'java'

    def run_command(self, *args):
        result = subprocess.run([self.java, '-Dfile.encoding=UTF-8', '-cp',
                                 os.pathsep.join([str(self.directory), self.jar]),
                                 'tech.huit.redis.util.RedisClusterManager'] + list(args),
                                cwd=str(self.directory), stdout=subprocess.PIPE,
                                stderr=subprocess.STDOUT, timeout=15)
        output = result.stdout.decode('utf-8')
        self.assertEqual(0, result.returncode, output)
        self.assertEqual([], self.server.unexpected, output)
        self.assertNotIn('Exception', output)
        return output

    def check_export(self, command, suffix):
        output = self.directory / 'export.jsonl'
        self.run_command(command, '*', str(output))
        records = [json.loads(line) for line in Path(str(output) + suffix).read_text(encoding='utf-8-sig').splitlines()]
        values = {item['key']: item['value'] for item in records}
        self.assertEqual({
            'string:key': 'hello "世界"\nnext',
            'hash:key': [{'key': 'field', 'value': 'value'}, {'key': '中文字段', 'value': '值'}],
            'list:key': ['a', 'b', 'c'],
            'set:key': ['one', 'two'],
            'zset:key': [{'score': -2.5, 'value': 'first'}, {'score': 1.25, 'value': 'second'}],
        }, values)
        cursors = [cmd[1] for cmd in self.server.commands if cmd[0].upper() == 'SCAN']
        self.assertEqual(['0', '9'], cursors)

    def test_standalone_export_preserves_data_and_scan_pages(self):
        self.check_export('exporth', '')

    def test_cluster_export_preserves_data_and_scan_pages(self):
        self.check_export('export', '.0')

    def test_help_does_not_require_a_reachable_cluster(self):
        (self.directory / 'conf.properties').write_text('REDIS_HOST=127.0.0.1\nREDIS_PORT=1\n')
        output = self.run_command('help')
        self.assertIn('export', output)
        self.assertEqual([], self.server.commands)

    def test_offline_analyze_does_not_connect_or_echo_password(self):
        (self.directory / 'conf.properties').write_text('REDIS_HOST=127.0.0.1\nREDIS_PORT=1\n')
        log = self.directory / 'monitor.log'
        log.write_text('1700000000.0 [0 127.0.0.1:12345] "PING"\n')
        output = self.run_command('analyze', 'filePath=' + str(log), 'password=wrapper-secret')
        self.assertIn('PING->1', output)
        self.assertNotIn('wrapper-secret', output)
        self.assertEqual([], self.server.commands)

    def test_node_analysis_preserves_debug_object_command(self):
        output = self.run_command('raminfo', '127.0.0.1:%s' % self.server.server_address[1])
        self.assertIn('scan total:5', output)
        commands = [cmd[:2] for cmd in self.server.commands if cmd[0].upper() == 'DEBUG']
        self.assertEqual([['DEBUG', 'OBJECT']] * 5, commands)


if __name__ == '__main__':
    unittest.main()
