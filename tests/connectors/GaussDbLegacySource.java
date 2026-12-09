package io.github.rivomesh;

/** Legacy source settings fixture used by product integration tests. */
final class GaussDbLegacySource {
    private GaussDbLegacySource() {}

    static GaussDbCaptureSettings captureSettings(PipelineConfig config) {
        if (config.historicalCapture() == null) return null;
        return ((GaussDbSourceProvider.Settings) PipelineSources.legacyTaskSettings(config)).capture();
    }
}
