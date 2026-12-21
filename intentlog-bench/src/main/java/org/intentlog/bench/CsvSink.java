package org.intentlog.bench;

import java.io.BufferedWriter;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Locale;

public final class CsvSink implements AutoCloseable {

    private final BufferedWriter writer;

    public CsvSink(final Path path, final String header) throws IOException {
        Files.createDirectories(path.getParent());
        this.writer = Files.newBufferedWriter(path);
        this.writer.write(header);
        this.writer.write('\n');
    }

    public void row(final String format, final Object... args) throws IOException {
        this.writer.write(String.format(Locale.ROOT, format, args));
        if (!format.endsWith("\n")) {
            this.writer.write('\n');
        }
    }

    @Override
    public void close() throws IOException {
        this.writer.close();
    }
}
