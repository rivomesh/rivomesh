package io.github.rivomesh.cdc;

import io.github.rivomesh.AnalyticalReader;

public final class StarRocksReader extends AnalyticalReader.Jdbc {
    public StarRocksReader() {
        super("STARROCKS","jdbc:mysql://",9030,"","com.mysql.cj.jdbc.Driver");
    }
}
