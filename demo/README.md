# WebSocket Client Demo
To run this demo, build and start `ffmpegd` and load `http://localhost:8080/demo` in your browser.

```
go build -v && ./ffmpegd
```

http://localhost:8080/demo/

## Example
Use the JavaScript WebSocket API to connect and send an encode payload based on the [ffmpeg-commander](https://ffmpeg-commander.com) JSON format:

```javascript
var wsUri = "ws://localhost:8080/ws";
var payload = {
    "format": {
        "container": "mp4",
        "clip": false
    },
    "video": {
        "codec": "libx264",
        "preset": "veryslow",
        "pass": "1",
        "crf": 23,
        "pixel_format": "auto",
        "frame_rate": "auto",
        "speed": "auto",
        "tune": "none",
        "profile": "none",
        "level": "none",
        "faststart": false,
        "size": "source",
        "width": "1080",
        "height": "1920",
        "format": "widescreen",
        "aspect": "auto",
        "scaling": "auto",
        "codec_options": ""
    },
    "audio": {
        "codec": "copy",
        "channel": "source",
        "quality": "auto",
        "sampleRate": "auto",
        "volume": "100"
    },
    "filter": {
        "deband": false,
        "deshake": false,
        "deflicker": false,
        "dejudder": false,
        "denoise": "none",
        "deinterlace": "none",
        "brightness": "0",
        "contrast": "1",
        "saturation": "0",
        "gamma": "0",
        "acontrast": "33"
    }
};
websocket = new WebSocket(wsUri);
websocket.send(JSON.stringify({
    type: 'encode',
    input: 'input.mp4',
    output: 'output.mp4',
    payload: JSON.stringify(payload) // The payload is sent as a JSON string.
}));
```

Paths are relative to the directory `ffmpegd` was started in. Encodes run one at a time, in the order they are sent.

## Ownership and reconnecting
Messages accept two optional fields so concurrent pages never share each other's events:

- `clientId`: a stable string identifying the browser. Store it (for example in `localStorage`) and send it on every message. A connection that reconnects with the same `clientId` is re-bound to the jobs it started.
- `id`: a caller-chosen id for one encode. Every progress and terminal message for that encode carries the same `id`, so a page can tell jobs apart.

```javascript
websocket.send(JSON.stringify({
    type: 'encode',
    clientId: 'browser-7f3a',
    id: 'job-42',
    input: 'input.mp4',
    output: 'output.mp4',
    payload: JSON.stringify(payload)
}));
```

Both fields are optional. Without them the server assigns an id and a per-connection `clientId`, and a bare `cancel` still targets the connection's own latest active job, so the original single-page flow is unchanged.

A status is delivered only to the client that owns the job. Reconnect and ask about earlier work with:

```javascript
// One specific job.
websocket.send(JSON.stringify({ type: 'query', clientId: 'browser-7f3a', id: 'job-42' }));
// Every job this client owns, newest first.
websocket.send(JSON.stringify({ type: 'query', clientId: 'browser-7f3a' }));
```

## Responses
The server sends progress about once a second while encoding:

```JSON
{"id":"job-42","state":"running","percent":34.68,"speed":"3.37x","fps":80.77}
```

Progress is measured against the length of the output, so it works for audio-only encodes and clips. For two-pass encodes, each pass is half the total. `percent` stays below 100 until the encode is finished. The legacy fields (`percent`, `speed`, `fps`) keep their meaning; `id`/`state` are additive and omitted by nothing an older client depends on.

A job first acknowledges that it was queued, then reports its state. Terminal states are `complete`, `failed` and `cancelled`, each emitted exactly once with no progress frame after it.

When the encode finishes:

```JSON
{"id":"job-42","state":"complete","percent":100,"speed":"","fps":0}
```

If the encode fails, or a message can't be read, `err` holds the reason, usually ffmpeg's error output:

```JSON
{"id":"job-42","state":"failed","percent":0,"speed":"","fps":0,"err":"Unknown encoder 'libaom-av1'"}
```

A query for a job that was cleaned up when its connection dropped, or that never existed, gets a definite answer rather than silence:

```JSON
{"id":"job-gone","state":"not_found","percent":0,"speed":"","fps":0}
```

## Cancelling
Stop one of your own encodes by id (or send a bare `cancel` for your latest active job):

```javascript
websocket.send(JSON.stringify({ type: 'cancel', clientId: 'browser-7f3a', id: 'job-42' }));
```

Cancellation works while the job is queued, while the input is being probed, and while ffmpeg is encoding. The server stops the process, removes the partial output and two-pass temp files, and replies once:

```JSON
{"id":"job-42","state":"cancelled","percent":0,"speed":"","fps":0,"cancelled":true}
```

A cancel can only touch a job the same `clientId` started. Cancelling another client's job id, or with no active job of your own, returns `not_found` and changes nothing. When a connection drops, its queued jobs are removed and its running/probing jobs are stopped, so nothing keeps the encoder busy after disconnect.

## Queue limit
The queue holds 100 waiting jobs. When it is full, only the new encode is rejected with a `failed` status; jobs already queued or running are unaffected.
