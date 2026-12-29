package io.github.rivomesh.cdc;

import com.fasterxml.jackson.databind.JsonNode;
import java.util.*;

/** Canonical float32 Dot layout. The unnamed legacy vector has no layout property. */
record QdrantLayout(int size, List<String> dense, List<String> sparse) {
    static final String PROPERTY = "qdrant.namedVectors";
    QdrantLayout {
        dense = dense.stream().sorted().toList();
        sparse = sparse.stream().sorted().toList();
        var names = new HashSet<String>();
        if (size < 1 || size > QdrantHttp.MAX_DIMENSIONS || dense.isEmpty() && !sparse.isEmpty())
            throw invalid();
        for (var list : List.of(dense,sparse)) for (String name : list)
            if (name.isBlank() || !names.add(name)) throw invalid();
    }
    static QdrantLayout parse(JsonNode params) {
        var vectors=params.path("vectors");
        var dense=new ArrayList<String>();
        var sparse=new ArrayList<String>();
        if (vectors.path("size").isIntegralNumber()) {
            if (params.path("sparse_vectors").size()!=0) throw invalid();
            return new QdrantLayout(dimension(vectors),List.of(),List.of());
        }
        int size=0;
        for (var entry : vectors.properties()) {
            int current=dimension(entry.getValue());
            if (size!=0 && current!=size) throw invalid();
            size=current;
            dense.add(entry.getKey());
        }
        for (var entry : params.path("sparse_vectors").properties()) {
            var spec=entry.getValue();
            if (spec.hasNonNull("modifier") || !"float32".equals(spec.path("index").path("datatype").asText("float32"))) throw invalid();
            sparse.add(entry.getKey());
        }
        return new QdrantLayout(size,dense,sparse);
    }
    private static int dimension(JsonNode def) {
        if (!def.path("size").canConvertToInt() || !def.path("size").isIntegralNumber()
                || !"Dot".equals(def.path("distance").asText()) || def.hasNonNull("multivector_config")
                || !"float32".equals(def.path("datatype").asText("float32"))) throw invalid();
        return def.path("size").intValue();
    }
    static QdrantLayout from(TableSchema schema,int size) throws Exception {
        var encoded=schema.properties.get(PROPERTY);
        var layout=encoded==null ? new QdrantLayout(size,List.of(),List.of()) : Codec.JSON.readValue(encoded,QdrantLayout.class);
        if (layout.size!=size || !Integer.toString(size).equals(schema.properties.getOrDefault("qdrant.vectorDimensions",Integer.toString(size))))
            throw new IllegalArgumentException("QDRANT_VECTOR_DIMENSION_MISMATCH");
        return layout;
    }
    Map<String,Object> definition() {
        var result=new HashMap<String,Object>();
        var spec=Map.of("size",size,"distance","Dot");
        var named=new TreeMap<String,Object>();
        dense.forEach(n->named.put(n,spec));
        result.put("vectors",dense.isEmpty()?spec:named);
        var indices=new TreeMap<String,Object>();
        sparse.forEach(n->indices.put(n,Map.of()));
        if (!indices.isEmpty()) result.put("sparse_vectors",indices);
        return result;
    }
    void validate(JsonNode value) {
        if (dense.isEmpty()) { QdrantHttp.verifyVector(value,size); return; }
        if (!value.isObject()) throw invalid();
        for (var e:value.properties()) {
            var v=e.getValue();
            if (dense.contains(e.getKey())) QdrantHttp.verifyVector(v,size);
            else {
                var indices=v.path("indices");
                if (!sparse.contains(e.getKey()) || !indices.isArray() || v.size()!=2) throw invalid();
                QdrantHttp.verifyVector(v.path("values"),indices.size());
                long last=-1;
                for (var i:indices) {
                    if (!i.isIntegralNumber() || !i.canConvertToLong() || i.longValue()<=last || i.longValue()>0xffffffffL) throw invalid();
                    last=i.longValue();
                }
            }
        }
    }
    static boolean same(JsonNode expected,JsonNode actual) {
        if (expected.isNumber()) return actual.isNumber() && Float.compare(expected.floatValue(),actual.floatValue())==0;
        if (expected.getNodeType()!=actual.getNodeType() || expected.size()!=actual.size()) return false;
        if (expected.isArray()) {
            for (int i=0;i<expected.size();i++) if (!same(expected.get(i),actual.get(i))) return false;
            return true;
        }
        if (!expected.isObject()) return expected.equals(actual);
        for (var e:expected.properties()) {
            var found=actual.path(e.getKey());
            if (e.getKey().equals("indices") ? !e.getValue().equals(found) : !same(e.getValue(),found)) return false;
        }
        return true;
    }
    private static IllegalArgumentException invalid() { return new IllegalArgumentException("QDRANT_DENSE_DOT_COLLECTION_REQUIRED"); }
}
