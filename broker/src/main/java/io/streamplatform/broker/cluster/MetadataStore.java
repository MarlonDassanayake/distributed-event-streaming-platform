package io.streamplatform.broker.cluster;

import io.streamplatform.protocol.metadata.ClusterMetadata;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;

/**
 * This broker's durable view of cluster metadata plus the highest controller
 * epoch it has ever acknowledged. The epoch is persisted <em>before</em> a vote
 * is granted or a snapshot accepted, so a restarted broker can never endorse
 * two controllers for the same epoch.
 */
public final class MetadataStore {

    private static final Logger log = LoggerFactory.getLogger(MetadataStore.class);

    private final Path metadataFile;
    private final Path epochFile;
    private final Object lock = new Object();
    private volatile ClusterMetadata metadata = ClusterMetadata.EMPTY;
    private volatile int knownControllerEpoch;

    public MetadataStore(Path dataDir) {
        this.metadataFile = dataDir.resolve("cluster-metadata.bin");
        this.epochFile = dataDir.resolve("controller-epoch");
        try {
            Files.createDirectories(dataDir);
            if (Files.exists(epochFile)) {
                knownControllerEpoch = Integer.parseInt(Files.readString(epochFile).trim());
            }
            if (Files.exists(metadataFile)) {
                metadata = ClusterMetadata.fromBytes(Files.readAllBytes(metadataFile));
                knownControllerEpoch = Math.max(knownControllerEpoch, metadata.controllerEpoch());
            }
        } catch (IOException | RuntimeException e) {
            log.warn("Could not load persisted metadata ({}); starting empty", e.toString());
        }
    }

    public ClusterMetadata current() {
        return metadata;
    }

    public int knownControllerEpoch() {
        return knownControllerEpoch;
    }

    /**
     * Grants a vote for {@code proposedEpoch} iff it is strictly newer than any
     * epoch seen so far, persisting the grant first.
     */
    public boolean tryGrantEpoch(int proposedEpoch) {
        synchronized (lock) {
            if (proposedEpoch <= knownControllerEpoch) return false;
            persistEpoch(proposedEpoch);
            knownControllerEpoch = proposedEpoch;
            return true;
        }
    }

    /**
     * Applies a metadata snapshot if it is not from a fenced controller and is
     * newer than what we hold. Returns the applied snapshot, or null if rejected.
     */
    public ClusterMetadata apply(ClusterMetadata snapshot) {
        synchronized (lock) {
            if (snapshot.controllerEpoch() < knownControllerEpoch) return null;
            ClusterMetadata current = metadata;
            if (snapshot.controllerEpoch() == current.controllerEpoch()
                    && snapshot.version() <= current.version()) {
                return null;
            }
            if (snapshot.controllerEpoch() < current.controllerEpoch()) return null;
            if (snapshot.controllerEpoch() > knownControllerEpoch) {
                persistEpoch(snapshot.controllerEpoch());
                knownControllerEpoch = snapshot.controllerEpoch();
            }
            metadata = snapshot;
            persistMetadata(snapshot);
            return snapshot;
        }
    }

    private void persistEpoch(int epoch) {
        try {
            Path tmp = epochFile.resolveSibling(epochFile.getFileName() + ".tmp");
            Files.writeString(tmp, Integer.toString(epoch),
                    StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING, StandardOpenOption.WRITE,
                    StandardOpenOption.SYNC);
            Files.move(tmp, epochFile, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to persist controller epoch", e);
        }
    }

    private void persistMetadata(ClusterMetadata snapshot) {
        try {
            Path tmp = metadataFile.resolveSibling(metadataFile.getFileName() + ".tmp");
            Files.write(tmp, snapshot.toBytes(),
                    StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING, StandardOpenOption.WRITE);
            Files.move(tmp, metadataFile, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to persist metadata", e);
        }
    }
}
