package com.alad.app.core.network

import android.util.Base64
import android.util.Log
import okhttp3.*
import okio.ByteString
import org.json.JSONArray
import org.json.JSONObject

class ALADWebSocketManager(private val client: OkHttpClient) {
    private var webSocket: WebSocket? = null
    var onBinaryMessageReceived: ((ByteArray) -> Unit)? = null
    var onTextMessageReceived: ((String) -> Unit)? = null
    var onSourceTextReceived: ((String) -> Unit)? = null
    var onTurnComplete: (() -> Unit)? = null
    var onStatusChanged: ((String) -> Unit)? = null

    companion object {
        private const val TAG = "ALADWebSocketManager"
        private val FEMALE_VOICE_NAMES = setOf("Achernar", "Aoede", "Autonoe", "Callirrhoe", "Despina", "Erinome", "Gacrux", "Kore", "Laomedeia", "Leda", "Pulcherrima", "Sulafat", "Vindemiatrix", "Zephyr")
        private const val GEMINI_WS_URL = "wss://generativelanguage.googleapis.com/ws/google.ai.generativelanguage.v1beta.GenerativeService.BidiGenerateContent"
    }

    private var isSetupComplete = false
    private var currentVoicePersona = "Kore"
    private var currentDubbingMode = "HYBRID"
    private var currentTargetDialect = ""
    // Guard against Gemini retransmitting an identical PCM payload in adjacent updates.
    // Only byte-for-byte duplicates are suppressed; genuinely repeated speech has
    // different PCM samples and is therefore preserved.
    private var lastAudioChunk: ByteArray? = null
    private var lastAudioChunkAtMs: Long = 0L

    fun connect(
        apiKey: String,
        sourceLang: String,
        targetLang: String,
        voicePersona: String = "Kore",
        dubbingMode: String = "HYBRID",
        targetDialect: String = ""
    ) {
        currentVoicePersona = "Kore"
        currentDubbingMode = dubbingMode
        currentTargetDialect = targetDialect
        val finalUrl = "$GEMINI_WS_URL?key=$apiKey"
        val request = Request.Builder().url(finalUrl).build()
        isSetupComplete = false
        lastAudioChunk = null
        lastAudioChunkAtMs = 0L

        webSocket = client.newWebSocket(request, object : WebSocketListener() {
            override fun onOpen(webSocket: WebSocket, response: Response) {
                if (webSocket !== this@ALADWebSocketManager.webSocket) return
                Log.d(TAG, "Connected to Gemini Live API")
                onStatusChanged?.invoke("Connected")
                sendGeminiSetup(targetLang, currentVoicePersona, currentDubbingMode, currentTargetDialect)
            }

            override fun onMessage(webSocket: WebSocket, text: String) {
                if (webSocket !== this@ALADWebSocketManager.webSocket) return
                try {
                    val json = JSONObject(text)

                    if (json.has("serverContent") || json.has("server_content")) {
                        val serverContent = json.optJSONObject("serverContent") ?: json.optJSONObject("server_content")
                        if (serverContent != null) {
                            // 1. Output transcription: translated text for live subtitles
                            val outputTranscription = serverContent.optJSONObject("outputTranscription")
                                ?: serverContent.optJSONObject("output_transcription")
                            if (outputTranscription != null) {
                                val translatedText = outputTranscription.optString("text", "")
                                if (translatedText.isNotEmpty()) {
                                    Log.d(TAG, "Live subtitle output: $translatedText")
                                    onTextMessageReceived?.invoke(translatedText)
                                }
                            }

                            // 2. Input transcription: source speech transcript
                            val inputTranscription = serverContent.optJSONObject("inputTranscription")
                                ?: serverContent.optJSONObject("input_transcription")
                            if (inputTranscription != null) {
                                val sourceText = inputTranscription.optString("text", "")
                                if (sourceText.isNotEmpty()) {
                                    Log.d(TAG, "Source speech input: $sourceText")
                                    onSourceTextReceived?.invoke(sourceText)
                                }
                            }

                            // 3. Model turn parts: audio PCM chunks & optional text parts
                            val modelTurn = serverContent.optJSONObject("modelTurn") ?: serverContent.optJSONObject("model_turn")
                            val parts = modelTurn?.optJSONArray("parts")
                            if (parts != null) {
                                for (i in 0 until parts.length()) {
                                    val part = parts.getJSONObject(i)

                                    if (part.has("text")) {
                                        val textDelta = part.optString("text", "")
                                        if (textDelta.isNotEmpty()) {
                                            Log.d(TAG, "Part text: $textDelta")
                                            onTextMessageReceived?.invoke(textDelta)
                                        }
                                    }

                                    val inlineData = part.optJSONObject("inlineData") ?: part.optJSONObject("inline_data")
                                    if (inlineData != null) {
                                        val base64Data = inlineData.getString("data")
                                        val audioBytes = Base64.decode(base64Data, Base64.DEFAULT)
                                        val now = android.os.SystemClock.elapsedRealtime()
                                        val previous = lastAudioChunk
                                        val isImmediateDuplicate = previous != null &&
                                            now - lastAudioChunkAtMs <= 1200L &&
                                            previous.contentEquals(audioBytes)
                                        if (isImmediateDuplicate) {
                                            Log.d(TAG, "Suppressed byte-identical repeated audio chunk")
                                        } else {
                                            lastAudioChunk = audioBytes.copyOf()
                                            lastAudioChunkAtMs = now
                                            onBinaryMessageReceived?.invoke(audioBytes)
                                        }
                                    }
                                }
                            }

                            // 4. Check for turn completion
                            val turnComplete = serverContent.optBoolean("turnComplete", false)
                                || serverContent.optBoolean("turn_complete", false)
                            if (turnComplete) {
                                Log.d(TAG, "Turn complete from Gemini Live API")
                                onTurnComplete?.invoke()
                            }
                        }
                    } else if (json.has("setupComplete") || json.has("setup_complete")) {
                        isSetupComplete = true
                        Log.d(TAG, "Gemini Setup Complete - Ready for audio streaming")
                        onStatusChanged?.invoke("Gemini Ready")
                        // Do not replay audio captured before Gemini became ready;
                        // that audio is already stale relative to the playing video.
                    } else if (json.has("error")) {
                        val errMessage = json.getJSONObject("error").optString("message", "Unknown error")
                        Log.e(TAG, "API Error: $errMessage")
                        onStatusChanged?.invoke("Error: $errMessage")
                    }
                } catch (e: Exception) {
                    Log.e(TAG, "Error parsing message", e)
                }
            }

            override fun onMessage(webSocket: WebSocket, bytes: ByteString) {
                if (webSocket !== this@ALADWebSocketManager.webSocket) return
                val text = bytes.utf8()
                onMessage(webSocket, text)
            }

            override fun onClosing(webSocket: WebSocket, code: Int, reason: String) {
                if (webSocket !== this@ALADWebSocketManager.webSocket) return
                isSetupComplete = false
                Log.d(TAG, "Closing: $code $reason")
                onStatusChanged?.invoke("Disconnected: $reason")
            }

            override fun onFailure(webSocket: WebSocket, t: Throwable, response: Response?) {
                if (webSocket !== this@ALADWebSocketManager.webSocket) return
                isSetupComplete = false
                Log.e(TAG, "WebSocket error", t)
                onStatusChanged?.invoke("Error: ${t.message}")
            }
        })
    }

    private fun sendGeminiSetup(targetLang: String, voicePersona: String, dubbingMode: String, targetDialect: String) {
        val targetLangCode = "ar" // Always translate every source language into Arabic Fusha.

        // Arabic output is deliberately locked to Modern Standard Arabic.
        // Keep profanity, insults and vulgar expressions faithful to the source:
        // translate their meaning, register and intensity without censorship.
        val languageInstruction =
            "Translate all incoming speech into contemporary, clear, simple Modern Standard Arabic (العربية الفصحى المعاصرة المبسطة) only. " +
                "Never use Iraqi, Egyptian, Levantine, Gulf, or any other colloquial dialect. The Arabic must express the same speech the actor actually says, not a polite rewrite or a summary. " +
                "Translate faithfully and completely without censorship, softening, sanitizing, omission, summarization, embellishment, or invention. " +
                "Preserve the speaker's exact meaning, intent, tone, emotional force, register, names, numbers, negations, and genuine repetitions. " +
                "Render vulgar, profane, insulting, sexual, and otherwise explicit speech directly in equally faithful fusha; do not replace it with milder or more polite wording. " +
                "Do not add explanations, examples, commentary, or words that were not spoken. If speech is unclear, do not guess or fabricate; translate only what is audible with confidence."

        val setupPayload = JSONObject().apply {
            put("setup", JSONObject().apply {
                put("model", "models/gemini-3.5-live-translate-preview")
                put("generationConfig", JSONObject().apply {
                    put("responseModalities", JSONArray().put("AUDIO"))

                    put("speechConfig", JSONObject().apply {
                        put("voiceConfig", JSONObject().apply {
                            put("prebuiltVoiceConfig", JSONObject().apply {
                                put("voiceName", "Kore")
                            })
                        })
                    })

                    put("translationConfig", JSONObject().apply {
                        put("targetLanguageCode", targetLangCode)
                        put("echoTargetLanguage", true)
                    })
                })

                put("systemInstruction", JSONObject().apply {
                    put("parts", JSONArray().put(JSONObject().apply {
                        put("text", "You are an expert real-time translator and live audio dubber. $languageInstruction Treat the incoming audio as ONE continuous source stream. Begin translating from the earliest available speech; do not wait for the speaker to finish a sentence. Produce one continuous translation in chronological order. Do not restart a phrase in a later audio response, do not repeat the last word from the previous response, and do not replay any already translated segment. Only repeat a word when the source speaker audibly repeats it. Never create a second parallel narration or a second version of the same phrase. When there is no new source speech, produce no audio. Preserve all audible content, meaning, names, numbers, negations, profanity and emotional intensity; never censor or sanitize. Do not invent or fill in unclear speech. For every generated audio response, use ONLY the built-in Kore voice. Speak in a clearly feminine adult woman voice with natural pacing and high clarity.")
                    }))
                })

                // Direct children of BidiGenerateContentSetup according to Google Gemini Live API specification
                put("inputAudioTranscription", JSONObject())
                put("outputAudioTranscription", JSONObject())
                put("sessionResumption", JSONObject().apply {
                    put("handle", JSONObject.NULL)
                })
            })
        }
        Log.d(TAG, "Gemini Live voice locked to Kore; requesting feminine speech output")
        Log.d(TAG, "Setup message payload: $setupPayload")
        webSocket?.send(setupPayload.toString())
    }

    fun sendAudioData(pcmData: ByteArray) {
        // Never queue pre-connection audio: replaying it creates obvious dubbing lag.
        if (!isSetupComplete) return
        sendAudioNow(Base64.encodeToString(pcmData, Base64.NO_WRAP))
    }

    private fun sendAudioNow(base64Audio: String) {
        val socket = webSocket ?: return
        // OkHttp buffers WebSocket sends internally. If that queue grows, discard
        // incoming stale capture frames until it drains instead of adding latency.
        if (socket.queueSize() > 64 * 1024L) return
        val inputPayload = JSONObject().apply {
            put("realtimeInput", JSONObject().apply {
                put("audio", JSONObject().apply {
                    put("mimeType", "audio/pcm;rate=16000")
                    put("data", base64Audio)
                })
            })
        }
        socket.send(inputPayload.toString())
    }

    fun disconnect() {
        isSetupComplete = false
        val oldSocket = webSocket
        webSocket = null
        oldSocket?.close(1000, "User requested stop")
        onStatusChanged?.invoke("Disconnected")
    }
}
