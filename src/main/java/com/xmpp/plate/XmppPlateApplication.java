package com.xmpp.plate;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.cloud.openfeign.EnableFeignClients;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.scheduling.annotation.EnableAsync;


@SpringBootApplication
@EnableAsync
@EnableFeignClients
@EnableKafka
public class XmppPlateApplication {

    public static void main(String[] args) {
        SpringApplication.run(XmppPlateApplication.class, args);
    }
}
