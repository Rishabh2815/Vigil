import { defineRailway, project, service, volume } from "railway/iac";

export default defineRailway(() => {
  const data = volume("vigil-data", {
    region: "asia-southeast1-eqsg3a",
    sizeMB: 3072,
  });

  const vigil = service("vigil", {
    build: {
      builder: "DOCKERFILE",
      dockerfilePath: "Dockerfile",
    },
    healthcheck: "/readyz",
    volumeMounts: {
      "/data": data,
    },
    env: {
      VIGIL_DATA_DIR: "/data",
      VIGIL_SHARDS: "1",
      VIGIL_FSYNC: "interval:100",
      RAILWAY_RUN_UID: "0",
    },
  });

  return project("vigil", {
    resources: [vigil, data],
  });
});
