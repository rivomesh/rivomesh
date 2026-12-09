package io.github.rivomesh.platform;

import java.util.Map;

/** Transport-independent task boundary; IAM/session/audit APIs remain separate. */
interface TaskControlPlane {
    default boolean localOnly(){return true;}
    Map<String,Object> invoke(TaskRequest request,AccessControl.Principal actor)throws Exception;
    default Map<String,Object> ownerQuery(TaskRequest request,AccessControl.Principal actor)throws Exception{return invoke(request,actor);}
    default Map<String,Object> ownerMessageNoticeCatalog(MessageNoticeCatalog.Selection selection,AccessControl.Principal actor)throws Exception{
        throw new TaskService.Conflict("OWNER_QUERY_UNAVAILABLE");
    }
    default Map<String,Object> ownerPublicationReceipt(TaskRequest request,AccessControl.Principal actor,
                                                         String authority,ControlCipher cipher)throws Exception{
        throw new TaskService.Conflict("OWNER_QUERY_UNAVAILABLE");
    }
}
