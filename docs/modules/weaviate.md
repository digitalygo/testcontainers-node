# Weaviate

## Install

```bash
npm install @testcontainers/weaviate --save-dev
```

## Examples

Choose an image from the [container registry](https://hub.docker.com/r/semitechnologies/weaviate) and substitute `IMAGE`.
Both examples use this helper to read Weaviate metadata with Node.js's built-in `fetch`:

<!--codeinclude-->
[](../../packages/modules/weaviate/src/weaviate-container.test.ts) inside_block:weaviateMetadataHelper
<!--/codeinclude-->

### Connect

<!--codeinclude-->
[](../../packages/modules/weaviate/src/weaviate-container.test.ts) inside_block:connectWeaviateHttp
<!--/codeinclude-->

### With modules

<!--codeinclude-->
[](../../packages/modules/weaviate/src/weaviate-container.test.ts) inside_block:connectWeaviateWithModules
<!--/codeinclude-->
