package org.openivm.spark.hunt;

import java.io.FilterOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.StandardOpenOption;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.FSDataOutputStream;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.LocalFileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.permission.FsPermission;
import org.apache.hadoop.util.Progressable;

public final class FaultLocalFs extends LocalFileSystem {
    private static final AtomicBoolean fired = new AtomicBoolean();

    private static boolean hit(Path path, String mode) {
        String root = System.getProperty("hunt.sync", "");
        return "true".equals(System.getProperty("hunt.armed"))
            && mode.equals(System.getProperty("hunt.fault"))
            && !root.isEmpty() && path.toUri().getPath().startsWith(root + "/")
            && !path.getName().contains("lease") && fired.compareAndSet(false, true);
    }

    private static void receipt(String text) throws IOException {
        Files.write(java.nio.file.Paths.get(System.getProperty("hunt.faultReceipt")),
            (text + "\n").getBytes(StandardCharsets.UTF_8), StandardOpenOption.CREATE, StandardOpenOption.APPEND);
    }

    private static void barrier(String text) throws IOException {
        receipt(text);
        while (true) {
            try {
                Thread.sleep(1000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IOException("Fault barrier interrupted", e);
            }
        }
    }

    @Override
    public FSDataOutputStream create(Path path, FsPermission permission, boolean overwrite, int buffer,
                                    short replication, long block, Progressable progress) throws IOException {
        if (hit(path, "503")) {
            receipt("503-before-create " + path.getName());
            throw new IOException("503 Service Unavailable: injected before state upload");
        }
        FSDataOutputStream delegate = super.create(path, permission, overwrite, buffer, replication, block, progress);
        boolean partial = hit(path, "partial");
        boolean stopped = hit(path, "upload-kill");
        boolean timeout = hit(path, "timeout-after");
        String createTarget = System.getProperty("hunt.createTarget", "");
        boolean precommit = "true".equals(System.getProperty("hunt.armed"))
            && "create-precommit-kill".equals(System.getProperty("hunt.fault"))
            && !createTarget.isEmpty() && path.toUri().getPath().startsWith(createTarget + "/")
            && path.getName().endsWith(".parquet") && fired.compareAndSet(false, true);
        if (!partial && !stopped && !timeout && !precommit) return delegate;
        OutputStream wrapped = new FilterOutputStream(delegate) {
            private boolean written;
            @Override
            public void write(byte[] bytes, int offset, int length) throws IOException {
                if (!written && length > 0) {
                    written = true;
                    if (partial || stopped) {
                        out.write(bytes, offset, Math.max(1, length / 2));
                        out.flush();
                        if (stopped) barrier("upload-half-written " + path.getName());
                        receipt("partial-upload " + path.getName());
                        throw new IOException("Injected partial state upload");
                    }
                }
                out.write(bytes, offset, length);
            }
            @Override
            public void close() throws IOException {
                super.close();
                if (precommit) barrier("create-parquet-closed-before-delta-commit " + path.getName());
                if (timeout) {
                    receipt("timeout-after-successful-close " + path.getName());
                    throw new java.net.SocketTimeoutException("Injected timeout after durable close");
                }
            }
        };
        return new FSDataOutputStream(wrapped, null);
    }

    @Override
    public FileStatus[] listStatus(Path path) throws IOException {
        FileStatus[] result = super.listStatus(path);
        if (hit(new Path(path, "listing"), "old-listing")) {
            receipt("old-empty-listing " + path.getName() + " actual=" + result.length);
            return new FileStatus[0];
        }
        return result;
    }

    @Override
    public FSDataInputStream open(Path path, int buffer) throws IOException {
        FSDataInputStream input = super.open(path, buffer);
        if (hit(path, "restore-kill")) barrier("restore-open " + path.getName());
        return input;
    }
}
