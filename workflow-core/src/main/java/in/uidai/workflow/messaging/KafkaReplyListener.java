package in.uidai.workflow.messaging;

import in.uidai.workflow.messaging.messages.IndexMasterTaskReply;
import in.uidai.workflow.messaging.messages.OriginTrackerTaskReply;
import io.temporal.client.WorkflowStub;
import io.temporal.client.WorkflowClient;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;
import java.lang.reflect.Method;

@Component
public class KafkaReplyListener {
    private static final Logger logger = LoggerFactory.getLogger(KafkaReplyListener.class);

    private final WorkflowClient workflowClient;

    public KafkaReplyListener(WorkflowClient workflowClient) {
        this.workflowClient = workflowClient;
    }

    @KafkaListener(topics = "index-master-reply", groupId = "index-master-task-temporal-group")
    public void handleIndexMasterReply(ConsumerRecord<String, Object> record) {
        logger.debug("Received command with key: {}", record.key());
        try {
            // Use reflection to get the required fields since we're avoiding import issues
            // String correlationId = getFieldValue(record.value(), "correlationId").toString();
            // String taskName = getFieldValue(record.value(), "taskName").toString();
            // String refId = getFieldValue(record.value(), "refId").toString();

            // logger.info("Processing index-master reply - correlationId: {}, taskName: {}", correlationId, taskName);

            if (record.value() instanceof IndexMasterTaskReply reply) {
                // Get the workflow stub using the correlation ID as workflow ID
                WorkflowStub workflowStub = workflowClient.newUntypedWorkflowStub(reply.correlationId().toString());

                // Determine the correct signal method based on task name
                String signalMethod = determineSignalMethodForIndexMaster(reply.taskName());

                // Signal the workflow with the appropriate method
                workflowStub.signal(signalMethod, reply);

                logger.info("Signaled workflow {} with signal method {} for task: {}",
                        reply.correlationId(), signalMethod, reply.refId());
            } else {
                logger.warn("Unknown command type: {} for key: {}",
                        record.value().getClass().getName(), record.key());
            }

        } catch (Exception e) {
            logger.error("Error signaling workflow for index master reply", e);
        }
    }

    @KafkaListener(topics = "origin-tracker-reply", groupId = "origin-tracker-task-temporal-group")
    public void handleOriginTrackerReply(ConsumerRecord<String, Object> record) {
        logger.debug("Received command with key: {}", record.key());
        try {
            // Use reflection to get the required fields
            // String correlationId = getFieldValue(record.value(), "correlationId").toString();
            // String taskName = getFieldValue(record.value(), "taskName").toString();
            // String refId = getFieldValue(record.value(), "refId").toString();

            // logger.info("Processing origin-tracker reply - correlationId: {}, taskName: {}",
            //         correlationId, taskName);

            if (record.value() instanceof OriginTrackerTaskReply reply) {

                // Get the workflow stub using the correlation ID as workflow ID
                WorkflowStub workflowStub = workflowClient.newUntypedWorkflowStub(reply.correlationId().toString());

                // Determine the correct signal method based on task name
                String signalMethod = determineSignalMethodForOriginTracker(reply.taskName());

                // Signal the workflow with the appropriate method
                workflowStub.signal(signalMethod, reply);

                logger.info("Signaled workflow {} with signal method {} for task: {}",
                        reply.correlationId(), signalMethod, reply.refId());
            } else {
                logger.warn("Unknown command type: {} for key: {}",
                        record.value().getClass().getName(), record.key());
            }
        } catch (Exception e) {
            logger.error("Error signaling workflow for origin tracker reply", e);
        }
    }


    private String determineSignalMethodForIndexMaster(String taskName) {
        logger.info("Task name:{}",taskName);
        return switch (taskName) {
            case "delete-index-master-entry" -> "indexMasterEntryCleaned";
            case "create-index-master-entry" -> "indexMasterEntryCreated";
            default -> {
                logger.warn("Unknown index master task name: {}, defaulting to indexMasterEntryCreated", taskName);
                yield "indexMasterEntryCreated";
            }
        };
    }

    private String determineSignalMethodForOriginTracker(String taskName) {
        logger.info("Origin tracker task name: {}", taskName);
        return switch (taskName) {
            case "delete-origin-tracker-entry" -> "originTrackerEntryCleaned";
            case "create-origin-tracker-entry" -> "originTrackerEntryCreate";
            default -> {
                logger.warn("Unknown origin tracker task name: {}, defaulting to originTrackerEntryCreate", taskName);
                yield "originTrackerEntryCreate";
            }
        };
    }
}
