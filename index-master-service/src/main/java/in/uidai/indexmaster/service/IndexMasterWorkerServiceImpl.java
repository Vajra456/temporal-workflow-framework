package in.uidai.indexmaster.service;

import in.uidai.indexmaster.messaging.IndexMasterCommandHandler;
import in.uidai.workflow.messaging.messages.IndexMasterTaskReply;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.util.UUID;


@Service
public class IndexMasterWorkerServiceImpl implements IndexMasterWorkerService {

    private static final Logger logger = LoggerFactory.getLogger(IndexMasterWorkerServiceImpl.class);
    private final KafkaTemplate<String, Object> kafkaTemplate;

    @Value("${index-master-service.reply-topic}")
    private String replyTopic;

    public IndexMasterWorkerServiceImpl(KafkaTemplate<String, Object> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    @Override
    public void deleteIndexMasterEntry(UUID correlationId, String refId, String uid, String eid) {
        logger.info("Deleting IndexMaster entry for RefId: {}, UID: {}, EID: {}", refId, uid, eid);

        // Create and send success event
        IndexMasterTaskReply event = new IndexMasterTaskReply(
                correlationId,
                refId,
                uid,
                eid,
                "delete-index-master-entry",
                true,
                "Task completed successfully"
        );

        kafkaTemplate.send(replyTopic, correlationId.toString(), event);

        logger.info("Successfully processed command for correlation ID: {}", correlationId);
    }

    @Override
    public void createIndexMasterEntry(UUID correlationId, String refId, String uid, String eid) {
        logger.info("Creating IndexMaster entry for RefId: {}, UID: {}, EID: {}", refId, uid, eid);

        // Create and send success event
        IndexMasterTaskReply event = new IndexMasterTaskReply(
                correlationId,
                refId,
                uid,
                eid,
                "create-index-master-entry",
                true,
                "Task completed successfully"
        );

        kafkaTemplate.send(replyTopic, correlationId.toString(), event);

        logger.info("Successfully processed command for correlation ID: {}", correlationId);
    }

    @Override
    public void updateIndexMasterEntry(UUID correlationId, String refId, String uid, String eid) {
        logger.info("Updating IndexMaster entry for RefId: {}, UID: {}, EID: {}", refId, uid, eid);
        // Implement update logic here
    }
}