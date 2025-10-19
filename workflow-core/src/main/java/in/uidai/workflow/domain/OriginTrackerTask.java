package in.uidai.workflow.domain;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;import lombok.Getter;
import lombok.Setter;
import java.time.LocalDate;
import java.util.UUID;

@Getter
@Setter
public class OriginTrackerTask {

    private final UUID taskId;
    private final String taskName;
    private final String refid;
    private final String uid;
    private final String eid;

    @JsonCreator
    public OriginTrackerTask(@JsonProperty("taskId") UUID taskId,
                           @JsonProperty("taskName") String taskName,
                           @JsonProperty("refid") String refid,
                           @JsonProperty("uid") String uid,
                           @JsonProperty("eid") String eid) {
        this.taskId = taskId;
        this.taskName = taskName;
        this.refid = refid;
        this.uid = uid;
        this.eid = eid;
    }

    @JsonProperty("refid")
    public String getRefid() {
        return refid;
    }

    @JsonProperty("uid")
    public String getUid() {
        return uid;
    }

    @JsonProperty("eid")
    public String getEid() {
        return eid;
    }

    @JsonProperty("taskName")
    public String getTaskName() {
        return taskName;
    }

    @JsonProperty("taskId")
    public String getTaskId() {
        return taskId.toString();
    }


}


