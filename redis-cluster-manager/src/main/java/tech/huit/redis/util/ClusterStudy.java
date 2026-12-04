package tech.huit.redis.util;


import redis.clients.jedis.HostAndPort;
import redis.clients.jedis.ConnectionPool;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisCluster;
import redis.clients.jedis.ConnectionPoolConfig;

import java.util.HashSet;
import java.util.Set;

/**
 *
 * @author huit
 */
public class ClusterStudy {

	public static void main(String[] args) throws Exception {
		Set<HostAndPort> nodes = new HashSet<HostAndPort>();
		nodes.add(new HostAndPort(SystemConf.get("REDIS_HOST"), SystemConf.get("REDIS_PORT",Integer.class)));
		ConnectionPoolConfig poolConfig = new ConnectionPoolConfig();
		poolConfig.setMaxTotal(500);
		poolConfig.setMaxIdle(10);
		poolConfig.setMinIdle(1);
		poolConfig.setMaxWaitMillis(30000);
		poolConfig.setTestWhileIdle(true);
		final JedisCluster cluster = new JedisCluster(nodes, 5000, 6, poolConfig);
		try {
			for (ConnectionPool pool : cluster.getClusterNodes().values()) {
				try (Jedis node = new Jedis(pool.getResource())) {
					System.out.println(node.waitReplicas(2, 5));
				}
			}
		} finally {
			cluster.close();
		}
	}

}
