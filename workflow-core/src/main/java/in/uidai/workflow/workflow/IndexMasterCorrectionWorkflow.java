package in.uidai.workflow.workflow;

import in.uidai.workflow.domain.IndexMasterTask;
import in.uidai.workflow.messaging.messages.IndexMasterTaskReply;
import in.uidai.workflow.messaging.messages.OriginTrackerTaskReply;
import io.temporal.workflow.SignalMethod;
import io.temporal.workflow.WorkflowInterface;
import io.temporal.workflow.WorkflowMethod;

@WorkflowInterface
public interface IndexMasterCorrectionWorkflow {

    @WorkflowMethod
    String correctIndexMasterEntry(IndexMasterTask request);

    @SignalMethod
    void originTrackerEntryCleaned(OriginTrackerTaskReply request);

    @SignalMethod
    void indexMasterEntryCleaned(IndexMasterTaskReply request);

    @SignalMethod
    void indexMasterEntryCreated(IndexMasterTaskReply request);

    @SignalMethod
    void originTrackerEntryCreate(OriginTrackerTaskReply request);

}
