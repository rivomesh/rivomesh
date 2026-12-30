package io.github.rivomesh.cdc;

import io.github.rivomesh.AnalyticalReader;

public final class DorisReader extends AnalyticalReader.Jdbc {
    @Override public boolean supportsSameProductApply() { return true; }

    public DorisReader() {
        super("DORIS","jdbc:mysql://",9030,"","com.mysql.cj.jdbc.Driver");
    }
}
