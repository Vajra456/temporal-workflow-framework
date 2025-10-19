package in.uidai.indexmaster.service;

import java.util.UUID;

public interface IndexMasterWorkerService {

    void deleteIndexMasterEntry(UUID correlationId,String refId, String uid, String eid);

    void createIndexMasterEntry(UUID correlationId, String refId, String uid, String eid);

    void updateIndexMasterEntry(UUID correlationId,String refId, String uid, String eid);
}
