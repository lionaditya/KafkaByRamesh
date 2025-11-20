# Section-3 Kafka Producer and Consumer -- String Message
# 8) Create and Setup Spring Boot project 
![alt text](image-13.png)![alt text](image-14.png)
# 9)Configure Kafka Producer and Consumer
https://docs.spring.io/spring-kafka/reference/quick-tour.html

![alt text](image-16.png)
```properties
spring.application.name=springboot-kafka-tutorial


# Configure Consumer
  # Configure apache kafka-server or kafka-broker
spring.kafka.consumer.bootstrap-servers: localhost:9092

# Need to provide group-id where consumer belongs to.
spring.kafka.consumer.group-id: myGroup

# Configure offset
spring.kafka.consumer.auto-offset-reset: earliest

#Configure Consumer key and value
spring.kafka.consumer.key-deserializer: org.apache.kafka.common.serialization.StringDeserializer
spring.kafka.consumer.value-deserializer: org.apache.kafka.common.serialization.StringDeserializer

# Configure Producer
  # we are using same kafka broker service for Producer
spring.kafka.producer.bootstrap-servers: localhost:9092

# Configure key-value for Producer
spring.kafka.producer.key-serializer: org.apache.kafka.common.serialization.StringSerializer
spring.kafka.producer.value-serializer: org.apache.kafka.common.serialization.StringSerializer
```

![alt text](image-17.png)![alt text](image-18.png)
# 10 ) Create Kafka Topic
![alt text](image-19.png)![alt text](image-20.png)
```java
package net.javaguides.springboot.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

@Configuration  //Acts as Java spring configuration class
public class KafkaTopicConfig {

    @Bean
    public NewTopic javaguidesTopic(){
        return TopicBuilder.name("javaguides")
                .build();
    }
}
```
# 11) Create Kafka Producer
```java
package net.javaguides.springboot.kafka;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

@Service
public class KafkaProducer {

    private static final Logger LOGGER= LoggerFactory.getLogger(KafkaProducer.class);

    //In order to send message to Kafka require KafkaTemplate
    private KafkaTemplate<String,String> kafkaTemplate;

    //Use Constructor based Dependency Injection

    public KafkaProducer(KafkaTemplate<String, String> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    //Create method to send message to Kafka topic (here kafk topic is javaguides)
    public void sendMessage(String message){
        LOGGER.info(String.format("Message sent === %s",message));

        kafkaTemplate.send("javaguides",message);
    }
}
```
### In log default property set by kafka
![alt text](image-21.png)
# 12) Create REST API to send Message
![alt text](image-22.png)
```java
package net.javaguides.springboot.controller;

import net.javaguides.springboot.kafka.KafkaProducer;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/v1/kafka")
public class MessageController {

    private KafkaProducer kafkaProducer;

    public MessageController(KafkaProducer kafkaProducer) {
        this.kafkaProducer = kafkaProducer;
    }

    //In order to get value from query parameter use @RequestParam annotation
    //  http:localhost:8080/api/v1/kafka/publish?message=hello world
    @GetMapping("/publish")
    public ResponseEntity<String> publish(@RequestParam("message") String message){
        kafkaProducer.sendMessage(message);
        return ResponseEntity.ok("Message sent to the topic");
    }
}
```

![alt text](image-23.png)
## Verify this message Hello World is sent to Topic or not
![alt text](image-24.png)
```properties
https://kafka.apache.org/quickstart

.\bin\windows\kafka-console-consumer.bat --topic javaguides --from-beginning --bootstrap-server localhost:9092
```
# 13. Create Kafka Consumer
![alt text](image-25.png)
```java
package net.javaguides.springboot.kafka;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

@Service
public class KafkaConsumer {


    private static final Logger LOGGER= LoggerFactory.getLogger(KafkaConsumer.class);

    //here we create suscribe method - which suscribe to particular topic
    // Use KafkaListener annotation for listening from topic
     //also provide consumer group id

    @KafkaListener(topics = "javaguides",groupId = "myGroup")
    public void consume(String message){
        LOGGER.info(String.format("Message received ==== > %s",message));
    }
}
```

![alt text](image-26.png)