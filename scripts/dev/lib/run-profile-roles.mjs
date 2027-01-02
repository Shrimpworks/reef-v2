export function expectedRolesForRunProfile(runProfile) {
  switch (runProfile) {
    case "materializer-soak":
      return {
        materializers: "online",
        projectors: "optional unless read-model freshness is being measured",
      };
    case "direct-nodb":
      return {
        materializers: "not expected",
        projectors: "not expected",
      };
    case "stream-ack":
      return {
        materializers: "not expected",
        projectors: "running",
      };
    default:
      return {
        materializers: "profile-specific",
        projectors: "profile-specific",
      };
  }
}
