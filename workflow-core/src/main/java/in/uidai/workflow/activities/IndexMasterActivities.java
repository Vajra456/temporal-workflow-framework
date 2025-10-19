package in.uidai.workflow.activities;

import in.uidai.workflow.domain.IndexMasterTask;
import in.uidai.workflow.domain.OriginTrackerTask;
import io.temporal.activity.ActivityInterface;

import java.util.UUID;

@ActivityInterface
public interface IndexMasterActivities {

    void deleteIndexMasterEntry(UUID correlationId, IndexMasterTask task);

    void deleteOriginTrackerEntry(UUID correlationId, OriginTrackerTask task);

    void createOriginTrackerEntry(UUID correlationId, OriginTrackerTask task);

    void createIndexMasterEntry(UUID correlationId, IndexMasterTask task);
}
