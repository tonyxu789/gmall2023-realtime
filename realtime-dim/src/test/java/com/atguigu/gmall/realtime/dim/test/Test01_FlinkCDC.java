package com.atguigu.gmall.realtime.dim.test;

import com.ververica.cdc.connectors.mysql.source.MySqlSource;
import com.ververica.cdc.connectors.mysql.table.StartupOptions;
import com.ververica.cdc.debezium.JsonDebeziumDeserializationSchema;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

public class Test01_FlinkCDC {

    public static void main(String[] args) throws Exception {
        // 1.环境准备
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        // 2.设置并行度
        env.setParallelism(1);
        env.enableCheckpointing(3000);

        // 3.使用FlinkCDC读取Mysql表变更

        MySqlSource<String> mySqlSource = MySqlSource.<String>builder()
                .hostname("haddoop102")
                .port(3306)
                .databaseList("db1", "db2")
                .tableList("")
                .username("")
                .password("")
                .startupOptions(StartupOptions.latest())
                .deserializer(new JsonDebeziumDeserializationSchema())
                .build();

        env.fromSource(mySqlSource, WatermarkStrategy.noWatermarks(), "Mysql Source")
                .print();

        env.execute("print mysql snapshot + binlog");

        /**
         * r:查询历史数据
         * c:新增
         * d:删除
         * u:更新
         */
    }
}
