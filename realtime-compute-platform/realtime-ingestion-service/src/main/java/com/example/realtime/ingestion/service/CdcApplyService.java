package com.example.realtime.ingestion.service;

import com.example.realtime.common.model.CdcMessage;
import org.apache.kafka.clients.consumer.ConsumerRecord;

import java.util.Map;

/**
 * 按表落 ODS 的统一接口。各表实现自己的 upsert/delete 逻辑。
 */
public interface CdcApplyService {

    /**
     * 将一条 CDC 消息应用到对应的 ODS 表。
     *
     * @param msg    解析后的 CDC 消息，不会为 {@code null}
     * @param record 原始 Kafka 记录，用于记录 topic / partition / offset
     */
    void apply(CdcMessage<Map<String, Object>> msg, ConsumerRecord<String, String> record);
}
