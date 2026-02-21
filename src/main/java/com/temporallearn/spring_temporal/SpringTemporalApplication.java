package com.temporallearn.spring_temporal;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.kafka.annotation.EnableKafka;

@SpringBootApplication
@EnableKafka
public class SpringTemporalApplication {

	public static void main(String[] args) {
		SpringApplication.run(SpringTemporalApplication.class, args);
	}

}
