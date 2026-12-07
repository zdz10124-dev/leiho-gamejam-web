// fetchPagesData(url, options) -> Promise<Response>，按原顺序流式读取游戏数据分片。
async function fetchPagesData(url, options) {
  const dataLength = 543128632;
  const partLength = 64 * 1024 * 1024;
  let bytesRead = 0;
  let partIndex = 0;
  let reader;

  const stream = new ReadableStream({
    async pull(controller) {
      while (bytesRead < dataLength) {
        if (!reader) {
          const partUrl = `${url}.part-${partIndex++}`;
          const response = await fetch(partUrl, { signal: options?.signal });
          if (!response.ok || !response.body) {
            throw new Error(`无法读取游戏资源 ${partUrl}（HTTP ${response.status}）`);
          }
          reader = response.body.getReader();
        }
        const { done, value } = await reader.read();
        if (done) {
          reader.releaseLock();
          reader = undefined;
          if (bytesRead !== partIndex * partLength) {
            throw new Error(`游戏资源分片 ${partIndex - 1} 长度不正确`);
          }
          continue;
        }
        bytesRead += value.length;
        if (bytesRead > Math.min(partIndex * partLength, dataLength)) {
          throw new Error(`游戏资源分片 ${partIndex - 1} 超出预期长度`);
        }
        controller.enqueue(value);
        if (bytesRead === dataLength) {
          await reader.cancel();
          controller.close();
        }
        return;
      }
    },
    cancel(reason) {
      return reader?.cancel(reason);
    },
  });
  return new Response(stream, {
    headers: { "Content-Length": String(dataLength) },
  });
}
