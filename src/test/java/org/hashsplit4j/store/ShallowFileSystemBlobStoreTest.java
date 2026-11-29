package org.hashsplit4j.store;

import java.io.File;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.junit.Assert;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

public class ShallowFileSystemBlobStoreTest {

    private static final String HASH = "0123456789abcdef0123456789abcdef01234567";

    @Rule
    public TemporaryFolder folder = new TemporaryFolder();

    @Test
    public void testBlobIsStoredTwoDirectoriesDeep() throws Exception {
        ShallowFileSystemBlobStore store = new ShallowFileSystemBlobStore(folder.getRoot());
        Assert.assertFalse(store.hasBlob(HASH));
        Assert.assertNull(store.getBlob(HASH));

        store.setBlob(HASH, "hello".getBytes());

        File expected = new File(folder.getRoot(), "01/23/" + HASH);
        Assert.assertEquals("hello", new String(Files.readAllBytes(expected.toPath())));
        Assert.assertTrue(store.hasBlob(HASH));
        Assert.assertEquals("hello", new String(store.getBlob(HASH)));
        try (Stream<Path> paths = Files.walk(folder.getRoot().toPath())) {
            List<Path> all = paths.collect(Collectors.toList());
            Assert.assertEquals(4, all.size()); // root, 01, 01/23 and the blob: no temp file, no deeper directories
        }
    }

    @Test
    public void testShortHashIsNotFound() {
        ShallowFileSystemBlobStore store = new ShallowFileSystemBlobStore(folder.getRoot());
        Assert.assertNull(store.getBlob("ab"));
        Assert.assertFalse(store.hasBlob("abc"));
    }
}
