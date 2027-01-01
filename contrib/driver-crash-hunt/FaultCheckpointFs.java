package org.apache.hadoop.fs.local;

import java.io.IOException;
import java.net.URI;
import java.net.URISyntaxException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.nio.file.StandardOpenOption;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;

public final class FaultCheckpointFs extends LocalFs {
    private static final AtomicBoolean fired = new AtomicBoolean();

    public FaultCheckpointFs(URI uri, Configuration conf) throws IOException, URISyntaxException {
        super(uri, conf);
    }

    private static void fail(String point, Path destination) throws IOException {
        String root = System.getProperty("hunt.streamRoot", "");
        String path = destination.toUri().getPath();
        boolean numeric = destination.getName().matches("[0-9]+");
        boolean offset = point.endsWith("offset") && path.contains("/offsets/") && numeric;
        boolean commit = point.endsWith("commit") && path.contains("/commits/") && numeric;
        if (!root.isEmpty() && path.startsWith(root + "/") && (offset || commit)
                && point.equals(System.getProperty("hunt.streamFault"))
                && fired.compareAndSet(false, true)) {
            Files.write(Paths.get(System.getProperty("hunt.faultReceipt")),
                (point + " " + destination.getName() + "\n").getBytes(StandardCharsets.UTF_8),
                StandardOpenOption.CREATE, StandardOpenOption.APPEND);
            throw new IOException("Injected ordinary streaming failure: " + point);
        }
    }

    @Override
    public void renameInternal(Path source, Path destination, boolean overwrite) throws IOException {
        fail("stream-before-offset", destination);
        fail("stream-before-commit", destination);
        super.renameInternal(source, destination, overwrite);
        fail("stream-after-offset", destination);
        fail("stream-after-commit", destination);
    }
}
