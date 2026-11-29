package org.hashsplit4j.store;

import io.milton.event.EventManager;
import java.io.File;
import java.io.IOException;

/**
 * A {@link FileSystem2BlobStore} that stores each blob two directories deep, as root/ab/cd/&lt;hash&gt; like git's object
 * store, instead of one directory per 3 characters of the hash. Every blob shares the same 256 + 65,536 directories, so
 * network filesystems such as EFS cache them and a cold read costs one lookup instead of about eleven.
 *
 */
public class ShallowFileSystemBlobStore extends FileSystem2BlobStore {

    public ShallowFileSystemBlobStore(File root) {
        super(root);
    }

    public ShallowFileSystemBlobStore(File root, EventManager eventManager) throws IOException {
        super(root, eventManager);
    }

    @Override
    protected File toFile(String hash) {
        if (hash.length() < 4) {
            return new File(root, hash); // not a real hash, so it is not found rather than throwing
        }
        File dir = new File(root, prefixDirs(hash));
        return new File(dir, hash);
    }

    /**
     * @param hash the blob's hex hash, at least 4 characters
     * @return the two directories the blob lives in, eg "ab/cd" for hash "abcdef..."
     */
    private static String prefixDirs(String hash) {
        String first = hash.substring(0, 2);
        String second = hash.substring(2, 4);
        return first + File.separator + second;
    }
}
