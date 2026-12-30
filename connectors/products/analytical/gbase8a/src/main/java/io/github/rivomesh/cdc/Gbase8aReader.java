package io.github.rivomesh.cdc;

import io.github.rivomesh.AnalyticalReader;

public final class Gbase8aReader extends AnalyticalReader.Jdbc {
    @Override public boolean supportsSameProductApply() { return true; }

    public Gbase8aReader() {
        super("GBASE_8A","jdbc:gbase://",5258,"?vcName=vc1&useSSL=false&characterEncoding=UTF-8","com.gbase.jdbc.Driver");
    }
    @Override protected String text(String name,int max){return "SUBSTR(CAST("+name+" AS CHAR),1,"+max+")";}
}
