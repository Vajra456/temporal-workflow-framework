package in.uidai.workflow.messaging.messages;

import java.util.UUID;

public record OriginTrackerTaskReply(
        UUID correlationId,
        String refId,
        String uid,
        String eid,
        String taskName,
        boolean success,
        String message
) { }
