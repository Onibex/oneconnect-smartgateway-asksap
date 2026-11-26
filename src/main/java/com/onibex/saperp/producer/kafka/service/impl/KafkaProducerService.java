/*
 * SPDX-License-Identifier: LicenseRef-PolyForm-Strict-1.0.0 OR LicenseRef-PolyForm-Free-Trial-1.0.0
 * Copyright (c) 2026 Onibex, LLC. All rights reserved.
 *
 * Part of Onibex OneConnect - Ask SAP.
 * Source-available under PolyForm Strict 1.0.0 / PolyForm Free Trial 1.0.0.
 * Commercial licenses: contact@onibex.com - see LICENSE.md.
 */

package com.onibex.saperp.producer.kafka.service.impl;

import com.onibex.saperp.producer.kafka.config.KafkaProducerConfig;
import com.onibex.saperp.producer.kafka.service.IKafkaProducerService;
import org.apache.kafka.clients.producer.Callback;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

import java.util.concurrent.Future;

@Service
public class KafkaProducerService implements IKafkaProducerService {

    Logger log = LoggerFactory.getLogger(KafkaProducerService.class);
    private KafkaProducerConfig kafkaProducerFactory;

    @Autowired
    KafkaProducerService(KafkaProducerConfig kafkaProducerFactory){
        this.kafkaProducerFactory=kafkaProducerFactory;
    }

    public Future<RecordMetadata> sendMessage(String topicName, String key, String value) {
        final ProducerRecord<String, String> record = new ProducerRecord<>(topicName, key, value);
        log.debug("-->Sending Record to topic={}, key={}, value={}",record.topic(),record.key(),record.value());
        Future<RecordMetadata> metadata=null;
        try {
            Producer<String, String> producer = kafkaProducerFactory.producer();
            metadata = producer.send(record);
        } catch (Exception e) {
            log.error("-->Error Sending Record to topic={}, value={}", record.topic(), record.value());
            e.printStackTrace();
        }
        return metadata;
    }

    public Future<RecordMetadata> sendMessage(String topicName,String value) {
        final ProducerRecord<String, String> record = new ProducerRecord<>(topicName, value);
        log.debug("-->Sending Record to topic={}, value={}",record.topic(),record.value());
        Future<RecordMetadata> metadata=null;
        try {
            Producer<String, String> producer = kafkaProducerFactory.producer();
            metadata = producer.send(record);
        } catch (Exception e) {
            log.error("-->Error Sending Record to topic={}, value={}", record.topic(), record.value());
            e.printStackTrace();
        }
        return metadata;
    }

    public void sendMessageAsync(String topicName, String key, String value) {
        final ProducerRecord<String, String> record = new ProducerRecord<>(topicName, key, value);
        log.debug("-->Sending Record to topic={}, key={}, value={}",record.topic(),record.key(),record.value());
            Producer<String, String> producer = kafkaProducerFactory.producer();
            producer.send(record, (metadataResponse, e) -> {
                if(e != null) {
                    log.info(e.getMessage());
                }
            });
    }

    public void sendMessageAsync(String topicName, String value) {
        final ProducerRecord<String, String> record = new ProducerRecord<>(topicName, value);
        log.debug("-->Sending Record to topic={}, key={}, value={}",record.topic(),record.value());
        Producer<String, String> producer = kafkaProducerFactory.producer();
        producer.send(record, (metadataResponse, e) -> {
            if(e != null) {
                log.info(e.getMessage());
            }
        });
    }

}
