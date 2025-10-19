package in.uidai.indexmaster.service;

import in.uidai.workflow.messaging.messages.IndexMasterTaskReply;
import in.uidai.workflow.messaging.messages.OriginTrackerTaskReply;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.util.UUID;

@Service
public class OriginTrackerWorkerServiceImpl implements OriginTrackerWorkerService{
    private static final Logger logger = LoggerFactory.getLogger(IndexMasterWorkerServiceImpl.class);
    private final KafkaTemplate<String, Object> kafkaTemplate;

    @Value("${index-master-service.origin-tracker-reply-topic}")
    private String replyTopic;

    public OriginTrackerWorkerServiceImpl(KafkaTemplate<String, Object> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    @Override
    public void deleteOriginTrackerEntry(UUID correlationId, String refId, String uid, String eid) {
        logger.info("Deleting origin Tracker entry for RefId: {}, UID: {}, EID: {}", refId, uid, eid);

        // Create and send success event
        OriginTrackerTaskReply event = new OriginTrackerTaskReply(
                correlationId,
                refId,
                uid,
                eid,
                "delete-origin-tracker-entry",
                true,
                "Task completed successfully"
        );

        kafkaTemplate.send(replyTopic, correlationId.toString(), event);

        logger.info("Successfully processed command for correlation ID: {}", correlationId);
    }

    @Override
    public void createOriginTrackerEntry(UUID correlationId, String refId, String uid, String eid) {
        logger.info("Create origin Tracker entry for RefId: {}, UID: {}, EID: {}", refId, uid, eid);

        // Create and send success event
        OriginTrackerTaskReply event = new OriginTrackerTaskReply(
                correlationId,
                refId,
                uid,
                eid,
                "create-origin-tracker-entry",
                true,
                "Task completed successfully"
        );

        kafkaTemplate.send(replyTopic, correlationId.toString(), event);

        logger.info("Successfully processed command for correlation ID: {}", correlationId);
    }

    @Override
    public void updateOriginTrackerEntry(UUID correlationId, String refId, String uid, String eid) {
        logger.info("Updating origin Tracker entry for RefId: {}, UID: {}, EID: {}", refId, uid, eid);

        // Create and send success event
        OriginTrackerTaskReply event = new OriginTrackerTaskReply(
                correlationId,
                refId,
                uid,
                eid,
                "update-origin-tracker-entry",
                true,
                "Task completed successfully"
        );

        kafkaTemplate.send(replyTopic, correlationId.toString(), event);

        logger.info("Successfully processed command for correlation ID: {}", correlationId);
    }
}
