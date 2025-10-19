package in.uidai.indexmaster.service;

import java.util.UUID;

public interface OriginTrackerWorkerService {
    void deleteOriginTrackerEntry(UUID correlationId, String refId, String uid, String eid);

    void createOriginTrackerEntry(UUID correlationId, String refId, String uid, String eid);

    void updateOriginTrackerEntry(UUID correlationId,String refId, String uid, String eid);
}
