(async () => {
  try {
    const root = await navigator.storage.getDirectory();
    const handle = await root.getFileHandle('sync.bin', {create: true});
    const access = await handle.createSyncAccessHandle();
    access.write(new Uint8Array([1, 2, 3, 4]));
    access.flush();
    const readBuffer = new Uint8Array(4);
    const readCount = access.read(readBuffer, {at: 0});
    access.write(new Uint8Array([5, 6]), {at: 1});
    access.truncate(3);
    const size = access.getSize();
    access.flush();
    access.close();
    const file = await handle.getFile();
    const stored = new Uint8Array(await file.arrayBuffer());
    postMessage({
      ok: true,
      readCount,
      read: Array.from(readBuffer),
      size,
      stored: Array.from(stored),
    });
  } catch (error) {
    postMessage({error: String(error && error.message || error)});
  }
})();
