const awsIot = require('aws-iot-device-sdk');
const { io } = require('socket.io-client');
const path = require('path');

console.log("Starting AWS IoT MQTT Publisher with Flask integration...\n");

// ─── AWS IoT Configuration ───────────────────────────────────────────────────
// Load all environment variables from .env file
try {
    const fs = require('fs');
    const dotenvPath = path.join(__dirname, '.env');
    if (fs.existsSync(dotenvPath)) {
        const envContent = fs.readFileSync(dotenvPath, 'utf8');
        const lines = envContent.split(/\r?\n/);
        for (const line of lines) {
            const trimmed = line.trim();
            if (trimmed && !trimmed.startsWith('#')) {
                const parts = trimmed.split('=');
                if (parts.length >= 2) {
                    const key = parts[0].trim();
                    const value = parts.slice(1).join('=').trim().replace(/^['"]|['"]$/g, '');
                    process.env[key] = value;
                }
            }
        }
    }
} catch (e) {
    console.warn("⚠️ Could not read .env file:", e.message);
}

const awsHost = process.env.AWS_IOT_ENDPOINT || 'a15sv3q34f6g1x-ats.iot.ap-south-1.amazonaws.com';
const awsRegion = process.env.AWS_REGION || 'ap-south-1';
const accessKeyId = process.env.AWS_ACCESS_KEY_ID;
const secretKey = process.env.AWS_SECRET_ACCESS_KEY;

let deviceOptions = {
    host: awsHost,
    clientId: 'vehicle-simulator-' + Date.now(),   // unique client ID to avoid conflicts
    keepalive: 60,                                  // send PINGREQ every 60s
    maximumReconnectTimeMs: 8000,
    baseReconnectTimeMs: 1000,
    minimumConnectionTimeMs: 5000,
    protocol: 'mqtts',
    keyPath: path.join(__dirname, 'certs', 'private.pem.key'),
    certPath: path.join(__dirname, 'certs', 'certificate.pem.crt'),
    caPath: path.join(__dirname, 'certs', 'AmazonRootCA1.pem')
};

console.log("🔒 AWS IoT: Connecting using X.509 Certificates (MQTTS)...");

const device = awsIot.device(deviceOptions);

// ─── State ───────────────────────────────────────────────────────────────────
const targetVin = process.argv[2] || 'SIM001';
const topic = `vehicle/${targetVin}/telemetry`;
const cmdTopic = `vehicle/${targetVin}/command`;
let awsConnected = false;
let flaskConnected = false;
let latestState = null;
let previousState = null;
let lastCloudCommandTime = 0;
let publishInterval = null;

// ─── Connect to Flask Simulator via SocketIO ─────────────────────────────────
const flaskUrl = process.argv[3] || 'http://127.0.0.1:5000';
const socket = io(flaskUrl, {
    transports: ['websocket', 'polling'],
    reconnection: true,
    reconnectionDelay: 2000,
});

socket.on('connect', () => {
    flaskConnected = true;
    console.log(`🔗 Connected to Flask Simulator at ${flaskUrl}`);
});

socket.on('disconnect', () => {
    flaskConnected = false;
    console.log('⚠️  Disconnected from Flask Simulator');
});

socket.on('state_update', (data) => {
    // If state changed LOCALLY (not triggered by a recent cloud command), publish back to the command topic
    if (previousState && (Date.now() - lastCloudCommandTime > 800)) {
        const publishLocalAction = (payload) => {
            console.log(`\n📤 LOCAL ACTION: Publishing ${JSON.stringify(payload)} to topic: [${cmdTopic}]`);
            device.publish(cmdTopic, JSON.stringify(payload), { qos: 1 });
        };

        if (data.music_playing !== previousState.music_playing) {
            publishLocalAction({ action: "set_music", playing: !!data.music_playing });
        }
        if (data.driver_door !== previousState.driver_door) {
            publishLocalAction({ action: "toggle_door" });
        }
        if (data.seatbelt !== previousState.seatbelt) {
            publishLocalAction({ action: "toggle_seatbelt" });
        }
        if (data.left_blinker !== previousState.left_blinker) {
            publishLocalAction({ action: "toggle_indicator", side: "left" });
        }
        if (data.right_blinker !== previousState.right_blinker) {
            publishLocalAction({ action: "toggle_indicator", side: "right" });
        }
        if (data.gear !== previousState.gear) {
            const gears = ['P', 'R', 'N', 'D'];
            publishLocalAction({ action: "set_gear", gear: gears[data.gear] || 'P' });
        }
    }
    
    previousState = Object.assign({}, data);
    latestState = data;
});

socket.on('connect_error', (err) => {
    if (!flaskConnected) {
        console.log(`⚠️  Flask not running at ${flaskUrl} — using mock data`);
    }
});

// ─── AWS IoT Connection ──────────────────────────────────────────────────────
device.on('connect', () => {
    awsConnected = true;
    console.log('✅ Connected to AWS IoT Core!');
    console.log(`🤖 Target Vehicle: ${targetVin}`);
    console.log(`📡 Publishing to topic: ${topic}\n`);

    // Subscribe to our own telemetry topic to verify round-trip delivery
    device.subscribe(topic, { qos: 1 }, (err) => {
        if (err) {
            console.log('⚠️  Self-subscribe failed — policy may not allow iot:Subscribe');
        } else {
            console.log(`👂 Self-subscribed to ${topic} (will show ECHO ✓ if messages round-trip)`);
        }
    });

    // Subscribe to COMMAND topic for bidirectional control
    device.subscribe(cmdTopic, { qos: 1 }, (err) => {
        if (err) {
            console.log('⚠️  Command subscribe failed — check IoT policy allows iot:Subscribe on command topic');
        } else {
            console.log(`🎮 Listening for commands on ${cmdTopic}`);
            console.log(`   Publish from AWS Console to control the simulator!\n`);
        }
    });

    // Prevent duplicate intervals on reconnect
    if (publishInterval) {
        clearInterval(publishInterval);
    }

    publishInterval = setInterval(publishTelemetry, 300);
});

// ─── publishTelemetry — module-level so message handler can call it ───────────
function publishTelemetry() {
    let payload;
    if (latestState && flaskConnected) {
        payload = {
            read_only: {
                speed: latestState.speed || 0,
                rpm: latestState.rpm || 0,
                steering_angle: latestState.steering || 0,
                indicators: {
                    left: latestState.left_blinker || false,
                    right: latestState.right_blinker || false
                },
                blind_spot: {
                    left: latestState.left_bsm || false,
                    right: latestState.right_bsm || false
                },
                adas: {
                    'BRAKE! Risk of Collision':                  latestState.fcw_active || false,
                    'Lane Departure Detected':                   latestState.lane_departure || false,
                    'BSM: Vehicle on Left':                      latestState.left_bsm || false,
                    'BSM: Vehicle on Right':                     latestState.right_bsm || false,
                    'Lead Car Moving':                           latestState.lead_car_moving || false,
                    'Steer Left to Start Lane Change Once Safe': latestState.lane_change_left || false,
                    'Steer Right to Start Lane Change Once Safe':latestState.lane_change_right || false,
                    'Speed Too High':                            latestState.speed_too_high || false
                }
            },
            common_bidirectional: {
                seatbelt: latestState.seatbelt || false,
                door_locked: !latestState.driver_door,
                gear: ['P', 'R', 'N', 'D'][latestState.gear] || 'P',
                music: {
                    playing: latestState.music_playing || false,
                    track: "Synthwave Drive"
                }
            }
        };
    } else {
        payload = {
            read_only: {
                speed: parseFloat((80.2 + (Math.random() - 0.5) * 2).toFixed(1)),
                rpm: Math.round(2456 + (Math.random() - 0.5) * 50),
                steering_angle: 0.0,
                indicators: { left: false, right: false },
                blind_spot: { left: false, right: false },
                adas: {
                    'BRAKE! Risk of Collision': false,
                    'Lane Departure Detected': false,
                    'BSM: Vehicle on Left': false,
                    'BSM: Vehicle on Right': false,
                    'Lead Car Moving': false,
                    'Steer Left to Start Lane Change Once Safe': false,
                    'Steer Right to Start Lane Change Once Safe': false,
                    'Speed Too High': false
                }
            },
            common_bidirectional: {
                seatbelt: true,
                door_locked: true,
                gear: 'D',
                music: { playing: false, track: "Mock Track" }
            }
        };
    }

    const src = flaskConnected ? '🟢 LIVE' : '🟡 MOCK';
    console.log(`${src} → [${topic}]: Speed ${payload.read_only.speed}km/h | Gear ${payload.common_bidirectional.gear}`);

    device.publish(topic, JSON.stringify(payload), { qos: 1 });
}

device.on('message', (incomingTopic, payload) => {
    let data;
    try {
        data = JSON.parse(payload.toString());
    } catch(e) {
        console.log("❌ Received non-JSON message");
        return;
    }

    // ── COMMAND from AWS Console → forward to Flask ──
    if (incomingTopic === cmdTopic) {
        lastCloudCommandTime = Date.now(); // Prevent echoing this back to the command topic
        console.log(`\n📥 CLOUD COMMAND: ${JSON.stringify(data)}`);

        if (!flaskConnected) {
            console.log('   ⚠️  Ignored: Flask Simulator not connected');
            return;
        }

        const action = data.action;
        let logMsg = '';

        if (action === 'set_music') {
            socket.emit('key_event', { key: 'm', action: 'set_music', playing: !!data.playing });
            logMsg = `Music -> ${data.playing ? 'PLAY' : 'PAUSE'}`;

        } else if (action === 'set_door') {
            socket.emit('set_state', { driver_door: !data.locked });
            logMsg = `Door -> ${data.locked ? 'LOCKED' : 'UNLOCKED'}`;
        } else if (action === 'toggle_door') {
            const currentDoor = latestState ? !!latestState.driver_door : false;
            const newDoor = !currentDoor;
            console.log(`   🚪 Door: current=${currentDoor} → new=${newDoor}`);
            socket.emit('set_state', { driver_door: newDoor });
            logMsg = `Door -> Toggle (now ${newDoor ? 'OPEN' : 'LOCKED'})`;

        } else if (action === 'set_seatbelt') {
            socket.emit('set_state', { seatbelt: !!data.fastened });
            logMsg = `Seatbelt -> ${data.fastened ? 'FASTENED' : 'UNFASTENED'}`;
        } else if (action === 'toggle_seatbelt') {
            const currentBelt = latestState ? !!latestState.seatbelt : true;
            const newBelt = !currentBelt;
            console.log(`   🪑 Seatbelt: current=${currentBelt} → new=${newBelt}`);
            socket.emit('set_state', { seatbelt: newBelt });
            logMsg = `Seatbelt -> Toggle (now ${newBelt ? 'FASTENED' : 'UNFASTENED'})`;

        } else if (action === 'set_gear') {
            const gearKeys = { 'P': 'p', 'R': 'r', 'N': 'n', 'D': 'g' };
            const gearKey = gearKeys[data.gear] || 'g';
            socket.emit('key_event', { key: gearKey, action: 'down' });
            logMsg = `Gear -> Shift to ${data.gear}`;

        } else if (action === 'set_indicator') {
            const isLeft  = data.side === 'left';
            const isRight = data.side === 'right';
            socket.emit('set_state', { left_blinker: isLeft, right_blinker: isRight });
            logMsg = `Indicator -> ${data.side || 'off'}`;
        } else if (action === 'toggle_indicator') {
            const side = data.side || 'left';
            if (side === 'left') {
                const cur = latestState ? latestState.left_blinker : false;
                socket.emit('set_state', { left_blinker: !cur, right_blinker: false });
                logMsg = `Indicator Left -> Toggle (now ${!cur ? 'ON' : 'OFF'})`;
            } else {
                const cur = latestState ? latestState.right_blinker : false;
                socket.emit('set_state', { left_blinker: false, right_blinker: !cur });
                logMsg = `Indicator Right -> Toggle (now ${!cur ? 'ON' : 'OFF'})`;
            }

        } else {
            console.log(`   ⚠️  Unknown action: ${action}`);
            return;
        }

        console.log(`   ✅ Executed: ${logMsg}`);

        // Trigger an immediate telemetry publish so the cloud sees the change instantly
        setTimeout(publishTelemetry, 150);
        return;
    }

    // ── Self-echo for telemetry verification ──
    console.log(`   ECHO ✓ received on [${incomingTopic}] — Speed: ${data.read_only ? data.read_only.speed : 'N/A'}km/h`);
});

device.on('offline', () => {
    console.log('📴 Device is OFFLINE — messages will queue');
});

device.on('reconnect', () => {
    console.log('🔄 Reconnecting to AWS IoT Core...');
});

device.on('error', (error) => {
    console.error('❌ MQTT Connection Error:', error.message || error);
    console.log('\nTroubleshooting:');
    console.log('  1. Check certs in ./certs/ folder (private.pem.key, certificate.pem.crt, AmazonRootCA1.pem)');
    console.log('  2. Verify the IoT policy allows iot:Connect, iot:Publish');
    console.log('  3. Check the host endpoint matches your AWS region');
});

device.on('close', () => {
    awsConnected = false;
    console.log('🔌 AWS IoT connection closed');
});

// ─── Graceful Shutdown ───────────────────────────────────────────────────────
process.on('SIGINT', () => {
    console.log('\n🛑 Shutting down...');
    if (publishInterval) clearInterval(publishInterval);
    socket.disconnect();
    device.end(false, () => {
        console.log('✅ Disconnected cleanly.');
        process.exit(0);
    });
});

console.log(`⏳ Connecting to AWS IoT Core and Flask Simulator (${flaskUrl})...`);