package io.github.rivomesh.api;

import java.sql.*;
import java.util.List;

/** Non-transactional readers receive an authorized projection, never user SQL. */
public interface StructuredQueryProvider extends RestrictedJdbcQueryProvider {
    List<QueryTable> tables(Endpoint endpoint,String schema,String table)throws SQLException;
    List<List<String>> read(Endpoint endpoint,Select select,List<Object> parameters,int limit)throws SQLException;
    @Override default boolean connectionRolesOnly(){return true;}
    @Override default boolean supportsIndependentProfile(){return false;}
    @Override default boolean supportsSavedQueries(){return true;}
    @Override default Connection open(Endpoint endpoint)throws SQLException{throw new SQLFeatureNotSupportedException();}
}
