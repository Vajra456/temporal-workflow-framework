package in.uidai.workflow.workflow;

import in.uidai.workflow.activities.IndexMasterActivities;
import in.uidai.workflow.domain.IndexMasterTask;
import in.uidai.workflow.domain.OriginTrackerTask;
import in.uidai.workflow.messaging.messages.IndexMasterTaskReply;
import in.uidai.workflow.messaging.messages.OriginTrackerTaskReply;
import io.temporal.activity.ActivityOptions;
import io.temporal.workflow.Workflow;
import org.slf4j.Logger;

import java.time.Duration;
import java.util.UUID;


public class IndexMasterCorrectionWorkflowImpl implements IndexMasterCorrectionWorkflow{

    private static final Logger logger = Workflow.getLogger(IndexMasterCorrectionWorkflowImpl.class);

    private final IndexMasterActivities activities = Workflow.newActivityStub(
            IndexMasterActivities.class,
            ActivityOptions.newBuilder()
                    .setStartToCloseTimeout(Duration.ofSeconds(60))
                    .setRetryOptions(io.temporal.common.RetryOptions.newBuilder()
                            .setMaximumAttempts(3)
                            .setInitialInterval(Duration.ofSeconds(1))
                            .setBackoffCoefficient(2.0)
                            .build())
                    .build()
    );

    private IndexMasterTaskReply indexMasterDeleteReply, indexMasterCreateReply;
    private OriginTrackerTaskReply originTrackerDeleteReply, originTrackerCreateReply;

    @Override
    public String correctIndexMasterEntry(IndexMasterTask request) {

        String workflowId = Workflow.getInfo().getWorkflowId();
        logger.info("Workflow ID: {}", workflowId);
        UUID correlationId = UUID.fromString(workflowId);

        logger.info("Deleting Index master entry {}",request.getRefid());
        IndexMasterTask deleteIndexMasterTask = new IndexMasterTask(
                UUID.fromString(request.getTaskId()),
                "delete-index-master-entry",
                request.getRefid(),
                request.getUid(),
                request.getEid()
        );
        activities.deleteIndexMasterEntry(correlationId, deleteIndexMasterTask );


        logger.info("Deleting Origin tracker entry {}",request.getRefid());
        OriginTrackerTask deleteOtTask = new OriginTrackerTask(
                UUID.fromString(request.getTaskId()),
                "delete-origin-tracker-entry",
                request.getRefid(),
                request.getUid(),
                request.getEid()
        );
        activities.deleteOriginTrackerEntry(correlationId, deleteOtTask );

        logger.info("Creating Index master entry {}",request.getRefid());
        IndexMasterTask newRequest = new IndexMasterTask(
                UUID.fromString(request.getTaskId()),
                "create-index-master-entry",
                request.getRefid(),
                request.getUid(),
                request.getEid()
        );
        activities.createIndexMasterEntry(correlationId, newRequest );

        logger.info("Creating Origin tracker entry {}",request.getRefid());
        OriginTrackerTask createOtTask = new OriginTrackerTask(
                UUID.fromString(request.getTaskId()),
                "create-origin-tracker-entry",
                request.getRefid(),
                request.getUid(),
                request.getEid()
        );
        activities.createOriginTrackerEntry(correlationId, createOtTask );

        // Wait for all replies via signals
        logger.info("Waiting for index master delete confirmation...");
        Workflow.await(() -> indexMasterDeleteReply != null);
        logger.info("Index master entry deleted with correlation ID: {}", indexMasterDeleteReply.correlationId());

        logger.info("Waiting for origin tracker delete confirmation...");
        Workflow.await(() -> originTrackerDeleteReply != null);
        logger.info("Origin tracker entry deleted with correlation ID: {}", originTrackerDeleteReply.correlationId());

        logger.info("Waiting for index master create confirmation...");
        Workflow.await(() -> indexMasterCreateReply != null);
        logger.info("Index master entry created with correlation ID: {}", indexMasterCreateReply.correlationId());

        logger.info("Waiting for origin tracker create confirmation...");
        Workflow.await(() -> originTrackerCreateReply != null);
        logger.info("Origin tracker entry created with correlation ID: {}", originTrackerCreateReply.correlationId());

        logger.info("🎉 All tasks completed successfully! Workflow finishing...");
        return "done";
    }

    @Override
    public void originTrackerEntryCleaned(OriginTrackerTaskReply reply) {
        logger.info("Received  {}",reply.correlationId());
        this.originTrackerDeleteReply = reply;
    }

    @Override
    public void indexMasterEntryCleaned(IndexMasterTaskReply reply) {
        logger.info("Received index master cleaned reply {}",reply.correlationId());
        this.indexMasterDeleteReply = reply;
    }

    @Override
    public void indexMasterEntryCreated(IndexMasterTaskReply reply) {
        logger.info("Received  index master task reply {}",reply.correlationId());
        this.indexMasterCreateReply = reply;
    }

    @Override
    public void originTrackerEntryCreate(OriginTrackerTaskReply reply) {
        logger.info("Received  {}",reply.correlationId());
        this.originTrackerCreateReply = reply;
    }
}
