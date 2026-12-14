# MinIO

## Install

```bash
npm install @testcontainers/minio --save-dev
```

## Examples

Install the [AWS SDK for JavaScript S3 client](https://www.npmjs.com/package/@aws-sdk/client-s3) for these examples:

```bash
npm install @aws-sdk/client-s3 --save-dev
```

Both examples use these imports and a helper to connect to MinIO:

```typescript
import { readFile } from "node:fs/promises";
import { CreateBucketCommand, HeadBucketCommand, HeadObjectCommand, PutObjectCommand, S3Client } from "@aws-sdk/client-s3";
import { MinioContainer } from "@testcontainers/minio";
```

<!--codeinclude-->
[](../../packages/modules/minio/src/minio-container.test.ts) inside_block:minioS3Client
<!--/codeinclude-->

Choose an image from the [container registry](https://images.chainguard.dev/directory/image/minio/versions) and substitute `IMAGE`.

### Upload a file

Place `dummy-file.txt` next to the test file.

<!--codeinclude-->
[](../../packages/modules/minio/src/minio-container.test.ts) inside_block:connectWithDefaultCredentials
<!--/codeinclude-->

### With credentials

<!--codeinclude-->
[](../../packages/modules/minio/src/minio-container.test.ts) inside_block:connectWithCustomCredentials
<!--/codeinclude-->
