package in.uidai.workflow.activities;


import in.uidai.workflow.domain.IndexMasterTask;
import in.uidai.workflow.domain.OriginTrackerTask;
import in.uidai.workflow.messaging.messages.IndexMasterTaskCommand;
import in.uidai.workflow.messaging.messages.OriginTrackerTaskCommand;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;

import java.util.UUID;

public class IndexMasterActivitiesImpl implements IndexMasterActivities{

    private static final Logger logger = LoggerFactory.getLogger(IndexMasterActivitiesImpl.class);

    private final KafkaTemplate<String, Object> kafkaTemplate;

    public IndexMasterActivitiesImpl(KafkaTemplate<String, Object> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }


    @Override
    public void deleteIndexMasterEntry(UUID correlationId, IndexMasterTask task) {
        logger.info("Sending delete index master command for refid {}", task.getRefid());

        IndexMasterTaskCommand command = new IndexMasterTaskCommand(
                correlationId, task.getTaskId(), task.getUid(),
                task.getEid(), task.getTaskName()
        );

        kafkaTemplate.send("index-master-commands", correlationId.toString(), command);

        logger.info("Index master Task Command Send with correlation ID: {}", correlationId);
    }

    @Override
    public void deleteOriginTrackerEntry(UUID correlationId, OriginTrackerTask task) {

        logger.info("Sending delete origin tracker command for refid {}", task.getRefid());

        OriginTrackerTaskCommand command = new OriginTrackerTaskCommand(
                correlationId, task.getTaskId(), task.getUid(),
                task.getEid(), task.getTaskName()
        );

        kafkaTemplate.send("origin-tracker-commands", correlationId.toString(), command);

        logger.info("Origin Tracker Task Command Send with correlation ID: {}", correlationId);

    }

    @Override
    public void createOriginTrackerEntry(UUID correlationId, OriginTrackerTask task) {

        logger.info("Sending create origin tracker command for refid {}", task.getRefid());

        OriginTrackerTaskCommand command = new OriginTrackerTaskCommand(
                correlationId, task.getTaskId(), task.getUid(),
                task.getEid(), task.getTaskName()
        );

        kafkaTemplate.send("origin-tracker-commands", correlationId.toString(), command);

        logger.info("Origin Tracker Task Command Send with correlation ID: {}", correlationId);
    }

    @Override
    public void createIndexMasterEntry(UUID correlationId, IndexMasterTask task) {
        logger.info("Sending delete origin tracker command for refid {}", task.getRefid());

        IndexMasterTaskCommand command = new IndexMasterTaskCommand(
                correlationId, task.getTaskId(), task.getUid(),
                task.getEid(), task.getTaskName()
        );

        kafkaTemplate.send("index-master-commands", correlationId.toString(), command);
        logger.info("Origin Tracker Task Command Send with correlation ID: {}", correlationId);
    }
}
