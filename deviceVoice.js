// deviceVoice.js — EC200 voice booking routes (hospital kiosk)
// Usage in server.js (just above app.listen):
//   require("./deviceVoice")(app, { express, Type, db, getCatalog, resolveItems, cleanText,
//     isValidPhone, safePublish, MQTT_TOPIC_CMD, generateGeminiContent, getGeminiStatus });

module.exports = function registerDeviceVoiceRoutes(app, deps) {
  const {
    express, Type, db, getCatalog, resolveItems, cleanText, isValidPhone,
    safePublish, MQTT_TOPIC_CMD, generateGeminiContent, getGeminiStatus,
  } = deps;

  const { spawn } = require("child_process");
  let ffmpegPath = null;
  try {
    ffmpegPath = require("ffmpeg-static");
  } catch (_) {
    console.warn("[DEVICE VOICE] ffmpeg-static not installed - AMR audio cannot be converted");
  }

  // Gemini does not accept AMR, so convert the EC200's compressed AMR to WAV here.
  function runFfmpeg(buf, inputArgs) {
    return new Promise((resolve, reject) => {
      const p = spawn(ffmpegPath, [
        "-hide_banner", "-loglevel", "error",
        ...inputArgs, "-i", "pipe:0",
        "-ac", "1", "-ar", "16000", "-f", "wav", "pipe:1",
      ]);
      const out = [];
      let err = "";
      p.stdout.on("data", (d) => out.push(d));
      p.stderr.on("data", (d) => (err += d));
      p.on("error", reject);
      p.on("close", (code) => {
        const wav = Buffer.concat(out);
        if (code === 0 && wav.length > 1000) resolve(wav);
        else reject(new Error("ffmpeg failed (code " + code + "): " + err.slice(0, 300)));
      });
      p.stdin.on("error", () => {});
      p.stdin.end(buf);
    });
  }

  async function amrToWav(buf) {
    if (!ffmpegPath) {
      const e = new Error("ffmpeg-static not installed (add it to package.json)");
      e.voiceCode = "E1";
      throw e;
    }
    const header = buf.slice(0, 9).toString("latin1");
    const forced = header.startsWith("#!AMR-WB") ? ["-f", "amrwb"] : ["-f", "amr"];
    try {
      return await runFfmpeg(buf, forced);
    } catch (e1) {
      console.warn("[DEVICE VOICE] forced AMR decode failed, trying auto-detect:", e1.message,
                   "| header:", JSON.stringify(header));
      try {
        return await runFfmpeg(buf, []);
      } catch (e2) {
        e2.voiceCode = "E2";
        throw e2;
      }
    }
  }

  const MONTHS = ["Jan","Feb","Mar","Apr","May","Jun","Jul","Aug","Sep","Oct","Nov","Dec"];
  const prettyDate = (iso) => {
    const m = /^(\d{4})-(\d{2})-(\d{2})$/.exec(iso || "");
    return m ? `${parseInt(m[3], 10)} ${MONTHS[parseInt(m[2], 10) - 1]} ${m[1]}` : iso;
  };

  const DEVICE_KEY = process.env.DEVICE_KEY || "change-me";
  const VOICE_MAX_BYTES = 3 * 1024 * 1024;
  const DEVICE_DRAFT_TTL_MS = 5 * 60 * 1000;

  const voiceUploads = new Map(); // session -> { deviceId, chunks, size, ts }
  const deviceDrafts = new Map(); // deviceId -> { draft, ts }

  setInterval(() => {
    const now = Date.now();
    for (const [k, v] of voiceUploads) if (now - v.ts > 5 * 60 * 1000) voiceUploads.delete(k);
    for (const [k, v] of deviceDrafts) if (now - v.ts > DEVICE_DRAFT_TTL_MS) deviceDrafts.delete(k);
  }, 60 * 1000);

  function requireDeviceKey(req, res) {
    if (req.get("x-device-key") !== DEVICE_KEY) {
      res.status(401).json({ status: "error", display: "Device not authorised." });
      return false;
    }
    return true;
  }

  const toScreenText = (s) =>
    cleanText(s).replace(/[\r\n\t]+/g, " ").replace(/\s+/g, " ").slice(0, 220);

  const normalizePhone = (p) => {
    let d = String(p || "").replace(/\D/g, "");
    if (d.length === 12 && d.startsWith("91")) d = d.slice(2);
    if (d.length === 11 && d.startsWith("0")) d = d.slice(1);
    return d;
  };

  const todayIST = () => new Date(Date.now() + 5.5 * 3600 * 1000).toISOString().split("T")[0];

  async function processDeviceVoice({ audioBuffer, mime, categoryKey, draft }) {
    const catalog = getCatalog(categoryKey);
    const { items } = resolveItems(categoryKey, null);
    const itemList = items.map((i) => `${i.id}: ${cleanText(i.name)} (${i.location})`).join(", ");

    const schema = {
      type: Type.OBJECT,
      properties: {
        transcript: { type: Type.STRING },
        visitorName: { type: Type.STRING },
        visitorPhone: { type: Type.STRING },
        matchedItemId: { type: Type.INTEGER },
        appointmentDate: { type: Type.STRING },
        appointmentTime: { type: Type.STRING },
        replyText: { type: Type.STRING },
      },
      required: ["transcript", "replyText"],
    };

    const prompt = `You are the voice front desk of a ${catalog.title}. A visitor spoke into a kiosk microphone.
The visitor may speak English, Hindi, Telugu or a mix. Today is ${todayIST()} (India time).
Details already collected earlier: ${JSON.stringify(draft)}.
Available ${catalog.itemLabel} IDs: ${itemList}.
Tasks:
1. Transcribe the audio.
2. Extract only what the visitor actually said: visitorName, visitorPhone (digits only),
   matchedItemId (pick the specialist matching the doctor or symptoms they mention),
   appointmentDate as YYYY-MM-DD (resolve "tomorrow", "Monday" etc.), appointmentTime like "10:30 AM".
   Never invent values; leave a field empty if not said.
3. replyText: what the kiosk screen should say next, in simple English using only ASCII characters,
   max 120 characters. Combine earlier details with new ones. If something is still missing,
   politely ask ONLY for the missing items (e.g. "Thanks Ravi. Please tell your 10-digit mobile number and preferred time.").
   If the audio was silent or unclear, ask them to speak again clearly.`;

    const contents = [
      { inlineData: { mimeType: mime, data: audioBuffer.toString("base64") } },
      { text: prompt },
    ];
    const baseConfig = { responseMimeType: "application/json", responseSchema: schema };

    let response;
    try {
      response = await generateGeminiContent({
        operation: "device voice booking",
        contents,
        // extraction needs no reasoning -> much faster
        config: { ...baseConfig, thinkingConfig: { thinkingBudget: 0 } },
      });
    } catch (err) {
      const msg = String(err?.message || err?.cause?.message || "");
      if (/thinking/i.test(msg) || getGeminiStatus(err) === 400) {
        console.warn("[DEVICE VOICE] retrying without thinkingConfig:", msg.slice(0, 200));
        response = await generateGeminiContent({ operation: "device voice booking", contents, config: baseConfig });
      } else {
        throw err;
      }
    }

    const ai = JSON.parse(response.text || "{}");
    console.log("[DEVICE VOICE] transcript:", ai.transcript);

    const merged = {
      visitorName: (ai.visitorName || draft.visitorName || "").trim(),
      visitorPhone: normalizePhone(ai.visitorPhone || draft.visitorPhone),
      matchedItemId: ai.matchedItemId || draft.matchedItemId || null,
      appointmentDate: (ai.appointmentDate || draft.appointmentDate || "").trim(),
      appointmentTime: (ai.appointmentTime || draft.appointmentTime || "").trim(),
    };
    const item = items.find((i) => i.id === parseInt(merged.matchedItemId));
    if (!item) merged.matchedItemId = null;

    // Server decides completeness — never trust the AI for this
    const missing = [];
    if (!merged.visitorName) missing.push("name");
    if (!isValidPhone(merged.visitorPhone)) missing.push("10-digit mobile number");
    if (!item) missing.push("doctor or problem");
    if (!/^\d{4}-\d{2}-\d{2}$/.test(merged.appointmentDate)) missing.push("date");
    if (!merged.appointmentTime) missing.push("time");

    if (missing.length) {
      return {
        status: "missing",
        draft: merged,
        display: toScreenText(ai.replyText) || `Please tell your ${missing.join(", ")}.`,
      };
    }

    const apptId = Math.floor(1000 + Math.random() * 9000);
    await db.insert({
      apptId,
      category: categoryKey,
      source: "EC200_VOICE",
      visitorName: cleanText(merged.visitorName),
      visitorPhone: merged.visitorPhone,
      itemId: item.id,
      itemName: item.name,
      location: item.location,
      date: merged.appointmentDate,
      time: merged.appointmentTime,
      status: "Scheduled",
      createdAt: new Date(),
    });

    const name = cleanText(merged.visitorName);
    const doctor = cleanText(item.name);
    const room = cleanText(item.location);
    const when = `${prettyDate(merged.appointmentDate)} at ${merged.appointmentTime}`;

    safePublish(
      MQTT_TOPIC_CMD,
      `SMS:${merged.visitorPhone}:Hi ${name}, your appointment #${apptId} with ${doctor} (${room}) is confirmed for ${when}.`
    );

    // Confirmation built from saved data so ID / room / time are always exact
    return {
      status: "booked",
      display: `Booked #${apptId} for ${name}. ${doctor}, ${room}, ${when}. SMS sent.`,
    };
  }

  // Simple check from a browser: https://<your-app>.onrender.com/api/device/voice/health
  app.get("/api/device/voice/health", (req, res) => {
    res.json({ ok: true, keyConfigured: DEVICE_KEY !== "change-me" });
  });

  app.post("/api/device/voice/chunk", express.raw({ type: "*/*", limit: "128kb" }), (req, res) => {
    console.log(`[DEVICE VOICE] chunk seq=${req.query.seq} bytes=${Buffer.isBuffer(req.body) ? req.body.length : "none"} ctype=${req.get("content-type")} key=${req.get("x-device-key") ? "present" : "MISSING"}`);
    if (!requireDeviceKey(req, res)) return;
    const { deviceId = "unknown", session } = req.query;
    const seq = parseInt(req.query.seq, 10);
    if (!session || Number.isNaN(seq) || !Buffer.isBuffer(req.body)) {
      return res.status(400).json({ ok: false, error: "bad chunk" });
    }

    let up = voiceUploads.get(session);
    if (!up) {
      up = { deviceId, chunks: [], size: 0, ts: Date.now() };
      voiceUploads.set(session, up);
    }
    if (seq < up.chunks.length) return res.json({ ok: true, dup: true }); // retried chunk
    if (seq > up.chunks.length) return res.status(409).json({ ok: false, expected: up.chunks.length });
    if (up.size + req.body.length > VOICE_MAX_BYTES) return res.status(413).json({ ok: false });

    up.chunks.push(req.body);
    up.size += req.body.length;
    up.ts = Date.now();
    res.json({ ok: true, received: up.size });
  });

  app.post("/api/device/voice/finish", async (req, res) => {
    if (!requireDeviceKey(req, res)) return;
    const { deviceId = "unknown", session, chunks, mime = "audio/wav", category = "hospital", reset } = req.body || {};
    const up = voiceUploads.get(session);
    voiceUploads.delete(session);

    if (!up || up.size < 1500 || (chunks && up.chunks.length !== Number(chunks))) {
      return res.json({ status: "error", display: "Audio did not arrive fully. Please tap RETRY." });
    }

    // New booking -> forget the previous caller's partial details
    if (reset) deviceDrafts.delete(deviceId);
    const prev = deviceDrafts.get(deviceId);
    const draft = prev ? prev.draft : {};

    const t0 = Date.now();
    try {
      let audioBuffer = Buffer.concat(up.chunks);
      let audioMime = mime;
      const isAmr = /amr/i.test(mime) || audioBuffer.slice(0, 5).toString() === "#!AMR";
      if (isAmr) {
        const before = audioBuffer.length;
        audioBuffer = await amrToWav(audioBuffer);
        audioMime = "audio/wav";
        console.log(`[DEVICE VOICE] AMR ${before} B -> WAV ${audioBuffer.length} B in ${Date.now() - t0} ms`);
      }

      const result = await processDeviceVoice({
        audioBuffer,
        mime: audioMime,
        categoryKey: category,
        draft,
      });
      console.log(`[DEVICE VOICE] AI + booking took ${Date.now() - t0} ms`);

      if (result.status === "missing") deviceDrafts.set(deviceId, { draft: result.draft, ts: Date.now() });
      else deviceDrafts.delete(deviceId);

      console.log(`[DEVICE VOICE] ${deviceId} -> ${result.status}: ${result.display}`);
      res.json({ status: result.status, display: toScreenText(result.display) });
    } catch (err) {
      const st = getGeminiStatus(err);
      const code = err.voiceCode ||
        (st === 429 || st === 503 ? "E4" : st === 400 || st === 401 || st === 403 ? "E5" : "E3");
      console.error(`[DEVICE VOICE ERROR ${code}]`, err?.message || err, err?.cause?.message || "");
      // E1 ffmpeg missing | E2 audio convert failed | E3 AI/other | E4 Gemini busy | E5 Gemini key/request
      res.json({
        status: "error",
        display: code === "E4"
          ? "Server is busy right now. Please tap RETRY."
          : `Sorry, something went wrong (${code}). Please tap RETRY.`,
      });
    }
  });

  console.log("[DEVICE VOICE] Routes registered: /api/device/voice/{health,chunk,finish}");
};
