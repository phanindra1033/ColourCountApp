package com.github.phanindra.demo;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.kstream.Grouped;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.KTable;
import org.apache.kafka.streams.kstream.Produced;

import java.util.Arrays;
import java.util.List;
import java.util.Properties;

public class ColorCountApp {
    public static void main(String[] args) {
        Properties properties=new Properties();
        properties.put(StreamsConfig.APPLICATION_ID_CONFIG,"colour-count");
        properties.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG,"172.27.27.137:9092");
        properties.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG,"earliest");
        properties.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.String().getClass());
        properties.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG,Serdes.String().getClass());
        properties.put(StreamsConfig.STATE_DIR_CONFIG,System.getProperty("state.dir","c:/kafka-streams/default"));


        StreamsBuilder builder=new StreamsBuilder();
        //step 1: we create the topic of users key to colours
        KStream<String,String> colorCount=builder.stream("colour-input");
        KStream<String,String> filteredData = colorCount
                //1 - we select a key that will be the user id (lowercase for safety)
                .filter((key,value)->value.contains(","))
                .selectKey((key,value)->value.split(",")[0].toLowerCase())
                .mapValues((key,value)->value.split(",")[1].toLowerCase())
                .filter((key,value)->Arrays.asList("red","green","blue").contains(value));
                filteredData.to("intermediate-topic");

                KTable<String,String> favouriateColours=builder.table("intermediate-topic");
                KTable<String,Long> result=favouriateColours.groupBy((key,value)->new KeyValue<>(value,value))
                        .count();
                result.toStream().to("colour-output",Produced.with(Serdes.String(),Serdes.Long()));


        KafkaStreams streams=new KafkaStreams(builder.build(),properties);
        streams.cleanUp();
        streams.start();
        Runtime.getRuntime().addShutdownHook(new Thread(streams::close));
    }
}


//colorCount.filter((a,b)->l.contains(b)).peek((a,b)-> System.out.println(a+" "+b));
//colorCount.filter((a,b)->{String[] parts=b.split(" "); return parts.length == 2 && l.contains(parts[1]);}).peek((a,b)->{String[] parts=b.split(" ");System.out.println(parts[0]+" "+parts[1]);});
//peek((a,b)->{String[] parts=b.split(" ");System.out.println(parts[0]+" "+parts[1]);});

        /*colorCount.filter((a,b)->{String[] parts=b.split(" "); return parts.length==2 && l.contains(parts[1]);})
                .map((a,b)->{String[] s=b.split(" "); return KeyValue.pair(a=s[0],b=s[1]);})//.peek((a,b)->System.out.println(b))
                .groupBy((a,b)->b)
                .count().toStream().peek((k,v)->System.out.println(k+"->"+v));*/
       /* KStream<String,String> filtereddata=colorCount.filter((key,value)->value.split(" ").length == 2)
                .selectKey((key,value)->value.split(" ")[0])
                .mapValues((key,value)->value.split(" ")[1].toLowerCase())
                .filter((key,value)->l.contains(value));
        filtereddata.peek((a,b)->System.out.println(b));

        filtereddata.to("test-temp");
        KTable<String,String> result=builder.table("test-temp");
        KTable<String ,Long> col_count=result
                .groupBy((a,b)->KeyValue.pair(b,b))
                .count();
        col_count.toStream().to("test-out", Produced.with(Serdes.String(),Serdes.Long()));*/