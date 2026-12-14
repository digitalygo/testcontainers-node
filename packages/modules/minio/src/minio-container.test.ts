import { readFile } from "node:fs/promises";
import {
  CreateBucketCommand,
  HeadBucketCommand,
  HeadObjectCommand,
  PutObjectCommand,
  S3Client,
} from "@aws-sdk/client-s3";
import { getImage } from "../../../testcontainers/src/utils/test-helper";
import { MinioContainer } from "./minio-container";

const IMAGE = getImage(__dirname);

describe("MinioContainer", { timeout: 240_000 }, () => {
  it("should connect and upload a file", async () => {
    // connectWithDefaultCredentials {
    await using container = await new MinioContainer(IMAGE).start();
    const client = createClient(container.getConnectionUrl(), "minioadmin", "minioadmin");

    const bucket = { Bucket: "test-bucket" };
    await client.send(new CreateBucketCommand(bucket));

    const file = await readFile(`${__dirname}/dummy-file.txt`);
    const object = { ...bucket, Key: "minio-test-file.txt" };
    await client.send(new PutObjectCommand({ ...object, Body: file }));

    const result = await client.send(new HeadObjectCommand(object));
    expect(result.$metadata.httpStatusCode).toEqual(200);
    expect(result.ContentLength).toEqual(file.length);
    // }
  });

  it("should work with custom credentials", async () => {
    // connectWithCustomCredentials {
    await using container = await new MinioContainer(IMAGE)
      .withUsername("AzureDiamond")
      .withPassword("hunter2!")
      .start();
    const client = createClient(container.getConnectionUrl(), "AzureDiamond", "hunter2!");

    const bucket = { Bucket: "test-bucket" };
    await client.send(new CreateBucketCommand(bucket));

    const result = await client.send(new HeadBucketCommand(bucket));
    expect(result.$metadata.httpStatusCode).toEqual(200);
    // }
  });
});

// minioS3Client {
function createClient(endpoint: string, accessKeyId: string, secretAccessKey: string): S3Client {
  return new S3Client({
    endpoint,
    forcePathStyle: true,
    region: "us-east-1",
    credentials: { accessKeyId, secretAccessKey },
  });
}
// }
