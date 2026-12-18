package io.github.rivomesh;

import io.github.rivomesh.api.SourcePosition;

public final class SlotCut {
    public static SourcePosition start(GaussDbCaptureSettings settings,String generation) throws Exception {
        try (var source=new GaussDbCdcSource(settings,generation)) { return source.configuredStart(); }
    }
}
