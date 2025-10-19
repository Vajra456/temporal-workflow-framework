package in.uidai.indexmaster.messaging;

import in.uidai.indexmaster.service.OriginTrackerWorkerService;
import in.uidai.workflow.messaging.messages.IndexMasterTaskReply;
import in.uidai.workflow.messaging.messages.IndexMasterTaskCommand;
import in.uidai.indexmaster.service.IndexMasterWorkerService;
import in.uidai.workflow.messaging.messages.OriginTrackerTaskCommand;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;


import java.util.UUID;

@Component
public class IndexMasterCommandHandler {
    private static final Logger logger = LoggerFactory.getLogger(IndexMasterCommandHandler.class);

    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final IndexMasterWorkerService indexMasterWorkerService;
    
    private final OriginTrackerWorkerService originTrackerWorkerService;
    
    public IndexMasterCommandHandler(KafkaTemplate<String, Object> kafkaTemplate,
                                     IndexMasterWorkerService indexMasterWorkerService, OriginTrackerWorkerService originTrackerWorkerService) {
        this.kafkaTemplate = kafkaTemplate;
        this.indexMasterWorkerService = indexMasterWorkerService; // Initialize as needed
        this.originTrackerWorkerService = originTrackerWorkerService;
    }


    @KafkaListener(topics = "index-master-commands")
    @Transactional
    public void handleCommand(ConsumerRecord<String, Object> record) {
        logger.debug("Received command with key: {}", record.key());

        // Handle deserialization errors
        if (record.value() == null) {
            logger.error("Received null message - likely deserialization failure for key: {}", record.key());
            return;
        }

        if (record.value() instanceof IndexMasterTaskCommand command) {
            handleIndexMasterCommand(command);
        } else {
            logger.warn("Unknown command type: {} for key: {}", 
                record.value().getClass().getName(), record.key());
        }
    }

    @KafkaListener(topics = "origin-tracker-commands")
    @Transactional
    public void handleOriginTrackerCommand(ConsumerRecord<String, Object> record) {
        logger.debug("Received command with key: {}", record.key());

        // Handle deserialization errors
        if (record.value() == null) {
            logger.error("Received null message - likely deserialization failure for key: {}", record.key());
            return;
        }

        if (record.value() instanceof OriginTrackerTaskCommand command) {
            handleOriginTrackerCommand(command);
        } else {
            logger.warn("Unknown command type: {} for key: {}",
                    record.value().getClass().getName(), record.key());
        }
    }


    private void handleOriginTrackerCommand(OriginTrackerTaskCommand command) {
        logger.info("Processing IndexMaster task command for correlation ID: {}", command.correlationId());

        try {
            // Process the command - for now just log the details
            logger.info("Processing task: {} for RefId: {}, UID: {}, EID: {}",
                    command.taskName(), command.refId(), command.uid(), command.eid());

            switch (command.taskName().toLowerCase()) {
                case "create-origin-tracker-entry":
                    originTrackerWorkerService.createOriginTrackerEntry( command.correlationId(), command.refId(), command.uid(), command.eid());
                    break;
                case "update-origin-tracker-entry":
                    originTrackerWorkerService.updateOriginTrackerEntry(command.correlationId(), command.refId(), command.uid(), command.eid());
                    break;
                case "delete-origin-tracker-entry":
                    originTrackerWorkerService.deleteOriginTrackerEntry(command.correlationId(), command.refId(), command.uid(), command.eid());
                    break;
                default:
                    logger.warn("Unknown task name: {}", command.taskName());
                    // In a real implementation, we would send a failure event here
                    return;
            }

            logger.info("Successfully processed command for correlation ID: {}", command.correlationId());

        } catch (Exception e) {
            logger.error("Error processing IndexMaster command for correlation ID: {}",
                    command.correlationId(), e);
            // In a real implementation, we would send a failure event here
        }
    }



    private void handleIndexMasterCommand(IndexMasterTaskCommand command) {
        logger.info("Processing IndexMaster task command for correlation ID: {}", command.correlationId());

        try {
            // Process the command - for now just log the details
            logger.info("Processing task: {} for RefId: {}, UID: {}, EID: {}", 
                command.taskName(), command.refId(), command.uid(), command.eid());

            switch (command.taskName().toLowerCase()) {
                case "create-index-master-entry":
                    indexMasterWorkerService.createIndexMasterEntry( command.correlationId(), command.refId(), command.uid(), command.eid());
                    break;
                case "update-index-master-entry":
                    indexMasterWorkerService.updateIndexMasterEntry(command.correlationId(), command.refId(), command.uid(), command.eid());
                    break;
                case "delete-index-master-entry":
                    indexMasterWorkerService.deleteIndexMasterEntry(command.correlationId(), command.refId(), command.uid(), command.eid());
                    break;
                default:
                    logger.warn("Unknown task name: {}", command.taskName());
                    // In a real implementation, we would send a failure event here
                    return;
            }

            logger.info("Successfully processed command for correlation ID: {}", command.correlationId());

        } catch (Exception e) {
            logger.error("Error processing IndexMaster command for correlation ID: {}",
                    command.correlationId(), e);
            // In a real implementation, we would send a failure event here
        }
    }
}
