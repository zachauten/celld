// The SIP Durable Object library.
import { createCall } from "./call.js";
import { checkTrunks } from "./core/net.js";
import { createRegistrar } from "./registrar.js";
import { createRouter, createScheduled } from "./router.js";
import { createTrunk } from "./trunk.js";

export function defineSip(configFn) {
  // Every read of the config refuses what would be silently ignored.
  const config = (env) => checkTrunks(configFn(env));
  // The exported name, not the class name, registers a Durable Object class.
  return {
    Call: createCall(config),
    Registrar: createRegistrar(config),
    Trunk: createTrunk(config),
    router: createRouter(config),
    scheduled: createScheduled(config),
  };
}
