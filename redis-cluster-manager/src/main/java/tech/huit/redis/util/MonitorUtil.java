package tech.huit.redis.util;

import java.io.BufferedReader;
import java.io.File;
import java.io.FileNotFoundException;
import java.io.FileReader;
import java.io.IOException;
import java.text.DecimalFormat;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.concurrent.atomic.AtomicLong;

import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisMonitor;

/**
 * java -cp redis-cluster-manager-jar-with-dependencies.jar com.jumei.util.MonitorUtil cmdFilter=ZREVRANGE isKeyStat=true isCmdDetail=true showTop=1000 host=172.20.16.48 port=5001 maxCountLine=5
 * java -cp redis-cluster-manager-jar-with-dependencies.jar com.jumei.util.MonitorUtil isKeyStat=true isCmdDetail=true showTop=1000 host=127.0.0.1 port=6209 maxCountLine=5
 *
 * 认证参数：password=密码，或 username=账号 password=密码。未提供时不认证。
 * java -cp redis-cluster-manager-jar-with-dependencies.jar tech.huit.redis.util.MonitorUtil host=127.0.0.1 port=6379 monitorTime=5 username=default password=your-password
 *
 * @author huit
 */
public class MonitorUtil {
	static int cmdTotal = 0;
	static Map<String, AtomicLong> cmdStat = new HashMap<String, AtomicLong>();
	static Map<String, AtomicLong> hostStat = new HashMap<String, AtomicLong>();
	static Map<String, AtomicLong> keyStat = new HashMap<String, AtomicLong>();
	static List<String> cmdList = new ArrayList<String>();
	static boolean isCmdDetail = false, isKeyStat;
	static int showTop = 10;
	static Integer port;
	static String filePath = "", ipFilter = "", cmdFilter = "", host;
	static String username = "", password = null;
	static long monitorTime = 0;
	public static String helpInfo = "ipFilter=10.0 cmdFilter=ZREVRANGE isKeyStat=true isCmdDetail=true showTop=1000 host=172.20.16.48 port=5001 monitorTime=5 [username=default] [password=your-password]";

	public static void main(String[] args) throws Exception {
//		args = "filePath=D:/20171019.log isKeyStat=true showTop=5".split(" ");
//		args = "filePath=D:/fc-redis.log isKeyStat=true showTop=5".split(" ");
		//args = "filePath=D:/redislog/ ipFilter=10.1.29.41 keyStat=false isCmdDetail=false".split(" ");
		//args = "filePath=D:/redislog/  keyStat=false isCmdDetail=true showTop=10".split(" ");
		//args = "filePath=D:/redislog/ cmdFilter=ZREVRANGE isKeyStat=true isCmdDetail=true showTop=1000".split(" ");
		//args = "filePath=D:/redislog/  cmdFilter=ZREVRANGE keyStat=false isCmdDetail=true showTop=10".split(" ");
		//args = "filePath=D:/redislog/ ipFilter=10.0.238.18 isCmdDetail=true".split(" ");
//		args = "filePath=D://monitor_redis_20170213095506.log ipFilter=10.16.31.135 isCmdDetail=true".split(" ");
		//args = helpInfo.split(" ");
		for (String arg : args) {
			String[] option = arg.split("=", 2);
			if (option.length != 2) {
				continue;
			}
			if (arg.startsWith("filePath=")) {
				filePath = option[1];
			} else if (arg.startsWith("ipFilter=")) {
				ipFilter = option[1];
			} else if (arg.startsWith("cmdFilter=")) {
				cmdFilter = option[1];
			} else if (arg.startsWith("isCmdDetail=")) {
				isCmdDetail = Boolean.valueOf(option[1]);
			} else if (arg.startsWith("isKeyStat=")) {
				isKeyStat = Boolean.valueOf(option[1]);
			} else if (arg.startsWith("showTop=")) {
				showTop = Integer.valueOf(option[1]);
			} else if (arg.startsWith("host=")) {
				host = option[1];
			} else if (arg.startsWith("port=")) {
				port = Integer.valueOf(option[1]);
			} else if (arg.startsWith("username=")) {
				username = option[1];
			} else if (arg.startsWith("password=")) {
				password = option[1];
			} else if (arg.startsWith("monitorTime=")) {
				monitorTime = Long.valueOf(option[1]) * 1000;
			} else {
				System.out.println(helpInfo);
				System.exit(0);
			}
		}
		System.out.println("filePath=" + filePath + " ipFilter=" + ipFilter + " cmdFilter=" + cmdFilter + " isKeyStat="
				+ isKeyStat + " isCmdDetail=" + isCmdDetail);

		if (monitorTime > 0) {
			onlineMonitor();
		} else {
			long beginTime = System.currentTimeMillis();
			File dir = new File(filePath);
			if (dir.isDirectory()) {
				for (File file : dir.listFiles()) {
					loadData(file);
				}
			} else if (dir.isFile()) {
				loadData(dir);
			}
			printStat();
			System.out.println("useTime:" + (System.currentTimeMillis() - beginTime));
		}
	}

	public static void onlineMonitor() {
		if (!username.isEmpty() && password == null) {
			throw new IllegalArgumentException("指定 username 时必须同时提供 password");
		}
		// 命令行参数已解析；只为未提供的连接参数读取旧配置。
		if (host == null) {
			host = SystemConf.get("REDIS_HOST");
		}
		if (port == null) {
			port = SystemConf.get("REDIS_PORT", Integer.class);
		}
		Jedis jedis = new Jedis(host, port);
		try {
			if (password != null) {
				jedis.connect();
				if (username.isEmpty()) {
					jedis.auth(password);
				} else {
					jedis.auth(username, password);
				}
			}
			JedisMonitor monitor = new JedisMonitor() {
				@Override
				public void onCommand(String command) {
					parseData(command);
				}
			};
			final long beginTime = System.currentTimeMillis();
			new Thread(new Runnable() {
				@Override
				public void run() {
					try {
						Thread.sleep(monitorTime);
					} catch (InterruptedException e) {
						e.printStackTrace();
					} finally {
						printStat();
						System.out.println("useTime:" + (System.currentTimeMillis() - beginTime));
						System.exit(0);
					}
				}

			}, "monitorTimer").start();
			jedis.monitor(monitor);
		} finally {
			jedis.close();
		}
	}

	public static void printStat() {
		if ("".equals(cmdFilter)) {
			System.out.println("命令统计");
			printStatMap(cmdStat);
		}
		if ("".equals(ipFilter)) {
			System.out.println("主机统计");
			printStatMap(hostStat);
		}
		System.out.println("操作Key统计");
		printStatMap(keyStat);
		if (!cmdList.isEmpty()) {
			int showCount = 0;
			synchronized (cmdList) {
				for (String cmdInfo : cmdList) {
					System.out.println(cmdInfo);
					showCount++;
					if (showCount > showTop) {
						break;
					}
				}
			}
		}
	}

	public static void parseData(String data) {
		if ("OK".equals(data)) {
			return;
		}
		int hostBegin = data.indexOf("[");
		int hostEnd = data.indexOf("]");

		double time;
		String clientIp = null;
		String clientIpPort;
		String cmdDetail = null;
		String[] cmdInfo = null;
		if (hostBegin > 0 && hostBegin > 0) {
			time = Double.valueOf(data.substring(0, hostBegin));
			clientIpPort = data.substring(hostBegin + 1, hostEnd).split(" ")[1];
			clientIp = clientIpPort.split(":")[0];
			cmdDetail = data.substring(hostEnd + 2);
			cmdInfo = cmdDetail.split(" ");
		}

		if (null != ipFilter && !clientIp.startsWith(ipFilter)) {
			return;//只统计指定主机
		}

		if (cmdInfo.length >= 1) {
			String key = cmdInfo[0].replace("\"", "");
			if (null != cmdFilter && !key.startsWith(cmdFilter)) {
				return;//只统计指定命令
			}

			cmdTotal++;

			if (isKeyStat && cmdInfo.length >= 2) {
				addstat(keyStat, cmdInfo[1]);
			}
			if (isCmdDetail) {
				synchronized (cmdList) {
					cmdList.add(cmdDetail);
				}
			}
			addstat(cmdStat, key);
			addstat(hostStat, clientIp);
		} else {
			System.out.println();
		}
	}

	public static void loadData(File file) throws IOException, FileNotFoundException {
		String data = null, key = null;
		//1476754442.972956 [0 10.0.238.18:9131] "PING"
		BufferedReader br = new BufferedReader(new FileReader(file));
		while ((data = br.readLine()) != null) {
			parseData(data);
		}
		br.close();
	}

	public static void addstat(Map<String, AtomicLong> stat, String key) {
		AtomicLong count = stat.get(key);
		if (null == count) {
			count = new AtomicLong();
			stat.put(key, count);
		}
		count.incrementAndGet();
	}

	public static void printStatMap(Map<String, AtomicLong> cmdStat) {
		if (cmdStat.isEmpty()) {
			return;
		}
		String cmd;
		List<Entry<String, AtomicLong>> arrayList = new ArrayList<Entry<String, AtomicLong>>(cmdStat.entrySet());
		Collections.sort(arrayList, new Comparator<Object>() {
			@SuppressWarnings("unchecked")
			public int compare(Object o1, Object o2) {
				Map.Entry<String, AtomicLong> obj1 = (Map.Entry<String, AtomicLong>) o1;
				Map.Entry<String, AtomicLong> obj2 = (Map.Entry<String, AtomicLong>) o2;

				if (obj2.getValue().longValue() > obj1.getValue().longValue()) {
					return 1;
				} else if (obj1.getValue().longValue() == obj2.getValue().longValue()) {
					return 0;
				} else {
					return -1;
				}
			}
		});

		Iterator<Entry<String, AtomicLong>> it = arrayList.iterator();
		double hitRatio = 0;
		int showCount = 0;
		while (it.hasNext()) {
			Entry<String, AtomicLong> entry = it.next();
			cmd = entry.getKey();
			Long count = entry.getValue().longValue();
			if (count > 0) {
				hitRatio = count / 0.01 / cmdTotal;
			}
			System.out.println(cmd + "->" + count + "(" + new DecimalFormat("#0.00").format(hitRatio) + "%)");
			showCount++;
			if (showCount > showTop) {
				break;
			}
		}
		System.out.println();
	}
}
