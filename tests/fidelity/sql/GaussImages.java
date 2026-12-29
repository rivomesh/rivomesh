package io.github.rivomesh;

import io.github.rivomesh.cdc.*;

class GaussImages {
    public static void main(String[] args)throws Exception{
        var t=new TableSchema();t.id="orders";t.database="app";t.name="orders";t.primaryKey.add("id");
        String[] names={"id","n","v","c","b","j","a","tz"};
        String[] oids={"20","1700","3969","90","17","3802","1009","1184"};
        var types=new TableSchema.Type[]{TableSchema.Type.INT64, TableSchema.Type.DECIMAL, TableSchema.Type.STRING,
                TableSchema.Type.STRING,TableSchema.Type.BYTES,TableSchema.Type.JSON,TableSchema.Type.STRING,TableSchema.Type.TIMESTAMP};
        for(int i=0;i<names.length;i++){
            var c=new TableSchema.Column();c.name=names[i];c.type=types[i];
            c.sourceType=i==6?GaussDbTextArray.SOURCE_TYPE:oids[i];
            t.properties.put("pg.oid."+names[i],oids[i]);
            t.columns.add(c);
        }
        String image="id[bigint]:42 n[numeric]:123.200000 v[nvarchar2]:'中文' c[clob]:'a''b' b[bytea]:'\\xff00' j[jsonb]:'{}' a[text[]]:'[0:1]={NULL,ab}' tz[timestamp with time zone]:'2026-12-29 01:00:00.123456+05:30'";
        String next=image.replace("123.200000","-0.000001").replace("2026-12-29 01:00:00.123456+05:30","2026-12-28 19:30:00.123456+00");
        var update=GaussDbNativeImage.decode(t,"21","table app.orders UPDATE: old-key: "+image+" new-tuple: "+next);
        assert update.before.get(1).value.equals("123.200000") && update.after.get(1).value.equals("-0.000001");
        assert update.before.get(7).value.equals(update.after.get(7).value);
        assert update.after.get(6).value.equals("[0:1]={NULL,ab}") && update.after.get(4).value.equals("/wA=");
        var deletion=GaussDbNativeImage.decode(t,"22","table app.orders DELETE: old-key: "+next);
        assert deletion.before.equals(update.after) && deletion.before.getFirst().value.equals("42");
        try{
            GaussDbNativeImage.decode(t,"23","table app.orders DELETE: old-key: id[bigint]:42");
            throw new AssertionError();
        }catch(RuntimeException expected){assert "GAUSSDB_CDC_FULL_ROW_IMAGE_REQUIRED".equals(expected.getMessage());}
        System.out.println("PASS GaussDB complete decimal/array/timezone images, update and delete, partial key rejection");
    }
}
