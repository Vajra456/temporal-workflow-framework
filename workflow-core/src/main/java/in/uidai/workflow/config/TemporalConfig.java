package in.uidai.workflow.config;

import in.uidai.workflow.activities.IndexMasterActivities;
import in.uidai.workflow.activities.IndexMasterActivitiesImpl;
import in.uidai.workflow.workflow.IndexMasterCorrectionWorkflowImpl;
import io.temporal.client.WorkflowClient;
import io.temporal.client.WorkflowClientOptions;
import io.temporal.serviceclient.WorkflowServiceStubs;
import io.temporal.serviceclient.WorkflowServiceStubsOptions;
import io.temporal.worker.Worker;
import io.temporal.worker.WorkerFactory;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.KafkaTemplate;


import jakarta.annotation.PreDestroy;

@Configuration
public class TemporalConfig {

    private static final Logger logger = LoggerFactory.getLogger(TemporalConfig.class);

    @Value("${temporal.service-address:${TEMPORAL_SERVICE_ADDRESS:localhost:7233}}")
    private String temporalServiceAddress;

    @Value("${temporal.namespace:default}")
    private String temporalNamespace;
    
    @Value("${temporal.task-queue:workflow-core-queue}")
    private String taskQueue;
    
    @Value("${temporal.worker.enabled:true}")
    private boolean workerEnabled;

    private WorkerFactory workerFactory;
    private Worker worker;

    @Bean
    @ConditionalOnMissingBean
    public WorkflowServiceStubs workflowServiceStubs() {
        // Connects to Temporal at 127.0.0.1:7233 by default
         WorkflowServiceStubsOptions options = WorkflowServiceStubsOptions.newBuilder()
                .setTarget(temporalServiceAddress)
                .build();
        return WorkflowServiceStubs.newServiceStubs(options);
    }

    @Bean
    @ConditionalOnMissingBean
    public WorkflowClient workflowClient(WorkflowServiceStubs serviceStubs) {
        WorkflowClientOptions options = WorkflowClientOptions.newBuilder()
                .setNamespace(temporalNamespace)
                .build();
        return WorkflowClient.newInstance(serviceStubs, options);
    }

    @Bean
    public IndexMasterActivities indexMasterActivities(KafkaTemplate<String, Object> kafkaTemplate) {
        return new IndexMasterActivitiesImpl(kafkaTemplate);
    }

    @Bean
    @ConditionalOnMissingBean
    public WorkerFactory workerFactory(WorkflowClient client, IndexMasterActivities indexMasterActivities) {
        
        workerFactory = WorkerFactory.newInstance(client);

        if(workerEnabled){
            worker = workerFactory.newWorker(taskQueue);
            worker.registerWorkflowImplementationTypes(IndexMasterCorrectionWorkflowImpl.class);
            
            worker.registerActivitiesImplementations(indexMasterActivities);
            logger.info("Registered IndexMasterActivities");

            workerFactory.start();
            logger.info("Started Temporal Worker Factory and workers...");
        } else {
            logger.info("Temporal Worker Factory and workers not started...");
        }

        return workerFactory;
    }


    @PreDestroy
    public void shutdownWorker() {
        if (workerFactory != null) {
            logger.info("Shutting down Temporal worker");
            workerFactory.shutdown();
        }
    }
}
