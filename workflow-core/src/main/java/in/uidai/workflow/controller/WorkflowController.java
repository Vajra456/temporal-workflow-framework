package in.uidai.workflow.controller;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import in.uidai.workflow.domain.IndexMasterTask;
import in.uidai.workflow.workflow.IndexMasterCorrectionWorkflow;
import io.temporal.client.WorkflowClient;
import io.temporal.client.WorkflowOptions;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import java.util.UUID;

@RestController
@RequestMapping("/api/workflow")
public class WorkflowController {
    
    private static final Logger logger = LoggerFactory.getLogger(WorkflowController.class);
    
    private final WorkflowClient workflowClient;
    private final String taskQueue;
    
    public WorkflowController(WorkflowClient workflowClient, @Value("${temporal.task-queue:workflow-core-queue}") String taskQueue) {
        this.workflowClient = workflowClient;
        this.taskQueue = taskQueue;
    }

    @PostMapping("/start")  
    public ResponseEntity<String> startWorkflow(@RequestBody IndexMasterTask indexMasterTask,
    @RequestHeader(value = "X-Correlation-Id", required = false) UUID correlationId) {

         if (correlationId == null) {
            correlationId = UUID.randomUUID();
        }
        
        logger.info("Received index master correction request with correlation ID: {}", correlationId);
        
        WorkflowOptions options = WorkflowOptions.newBuilder()
                .setTaskQueue(taskQueue)
                .setWorkflowId(correlationId.toString())
                .build();
        
        IndexMasterCorrectionWorkflow workflow = workflowClient.newWorkflowStub(IndexMasterCorrectionWorkflow.class, options);

        logger.info("Workflow started with ID: {}", correlationId);

        // Start workflow asynchronously
        WorkflowClient.start(workflow::correctIndexMasterEntry, indexMasterTask);
        
        logger.info("Workflow completed for ID: {}", correlationId);
        
        return ResponseEntity.ok(correlationId.toString());
        
    }
}

