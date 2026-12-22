// The SIP Durable Object library.
import { createCall } from "./call.js";
import { createRegistrar } from "./registrar.js";
import { createRouter, createScheduled } from "./router.js";
import { createTrunk } from "./trunk.js";

export function defineSip(configFn) {
  // The exported name, not the class name, registers a Durable Object class.
  return {
    Call: createCall(configFn),
    Registrar: createRegistrar(configFn),
    Trunk: createTrunk(configFn),
    router: createRouter(configFn),
    scheduled: createScheduled(configFn),
  };
}
