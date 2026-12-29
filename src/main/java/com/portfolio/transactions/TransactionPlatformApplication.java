package com.portfolio.transactions;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

import java.util.TimeZone;

@SpringBootApplication
@EnableScheduling
public class TransactionPlatformApplication {

    public static void main(String[] args) {
        System.out.println("JVM Timezone: " + TimeZone.getDefault().getID());
        System.out.println("user.timezone: " + System.getProperty("user.timezone"));
        SpringApplication.run(TransactionPlatformApplication.class, args);

    }
}
