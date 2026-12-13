const mqtt = require("mqtt");
const NormalSdk = require("@normalframework/applications-sdk");

function sanitizeSegment(value, fallback = "unknown") {
  const cleaned = String(value ?? "")
    .trim()
    .toLowerCase()
    .replace(/[^a-z0-9._-]+/g, "-")
    .replace(/^-+|-+$/g, "");
  return cleaned || fallback;
}

function buildFlatTopic(prefix, point) {
  const site = sanitizeSegment(point.siteRef || point.site || "site", "site");
  const equipment = sanitizeSegment(
    point.equipRef || point.equipment || point.parentName || "equip",
    "equip"
  );
  const pointName = sanitizeSegment(point.name || point.label || point.id, "point");
  return `${prefix}/${site}/${equipment}/${pointName}`;
}

function connectOnce(brokerUrl, options) {
  return new Promise((resolve, reject) => {
    const client = mqtt.connect(brokerUrl, options);
    const onConnect = () => {
      cleanup();
      resolve(client);
    };
    const onError = (err) => {
      cleanup();
      client.end(true);
      reject(err);
    };
    function cleanup() {
      client.off("connect", onConnect);
      client.off("error", onError);
    }
    client.on("connect", onConnect);
    client.on("error", onError);
  });
}

function publishAsync(client, topic, payload, opts) {
  return new Promise((resolve, reject) => {
    client.publish(topic, payload, opts, (err) => {
      if (err) reject(err);
      else resolve();
    });
  });
}

module.exports = async ({ points, sdk, config }) => {
  const brokerUrl = (config?.mqttBrokerUrl || "").trim();
  const topicPrefix = sanitizeSegment(config?.topicPrefix || "normal/flat", "normal/flat");
  const qos = Number(config?.qos ?? 1);
  const retain = Boolean(config?.retain ?? true);
  const username = config?.mqttUsername || undefined;
  const password = config?.mqttPassword || undefined;

  if (!brokerUrl) {
    sdk.logEvent("Missing mqttBrokerUrl in hook configuration; skipping publish.");
    return;
  }

  if (!points || points.length === 0) {
    sdk.logEvent("No bound points available for flat MQTT publish.");
    return;
  }

  let client;
  try {
    client = await connectOnce(brokerUrl, {
      clientId: `nf-hook-${sdk.groupKey || "default"}-${Date.now()}`,
      clean: true,
      connectTimeout: 5000,
      username,
      password,
    });

    let publishedCount = 0;
    for (const point of points) {
      const [reading, readError] = await point.read();
      const rawValue = readError
        ? point.latestValue?.value
        : (reading?.value ?? point.latestValue?.value);

      if (rawValue === undefined || rawValue === null) continue;

      const topic = buildFlatTopic(topicPrefix, point);
      const flatPayload = JSON.stringify({
        point: point.name || point.id,
        value: rawValue,
        unit: point.unit || "",
        group: sdk.groupKey || null,
        timestamp: reading?.timestamp || point.latestValue?.timestamp || new Date().toISOString(),
      });

      await publishAsync(client, topic, flatPayload, { qos, retain });
      publishedCount += 1;
    }

    sdk.logEvent(`Published ${publishedCount} flat MQTT messages to ${brokerUrl}.`);
  } catch (err) {
    sdk.logEvent(`Flat MQTT hook error: ${err.message || err}`);
  } finally {
    if (client) client.end();
  }
};