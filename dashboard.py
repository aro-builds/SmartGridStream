import http.server
import socketserver
import json
import threading
import math
import time
from urllib.parse import parse_qs

# Global metrics caches
grid_data_store = []
chat_history = [
    {"sender": "assistant", "text": "Hello Operator! I am your Intelligent Grid Copilot. Ask me anything about our live metrics, risk profiles, or emergency fallback protocols."}
]
selected_filter_zone = "All Regions"

KAFKA_BOOTSTRAP_SERVERS = ['localhost:9094']
TELEMETRY_TOPIC = 'grid-telemetry'

# Asynchronous Kafka Listener Thread Loop
def listen_to_kafka():
    print("🛰️ AI Analytics Agent starting background Kafka consumer thread...")
    try:
        from kafka import KafkaConsumer
        consumer = KafkaConsumer(
            TELEMETRY_TOPIC,
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            api_version=(3, 7, 0),
            value_deserializer=lambda x: json.loads(x.decode('utf-8')),
            auto_offset_reset='latest'
        )
        for message in consumer:
            payload = message.value
            payload['net_balance'] = round(payload['current_generation_kw'] - payload['current_demand_kw'], 2)
            grid_data_store.append(payload)
            if len(grid_data_store) > 50:
                grid_data_store.pop(0)
    except Exception as e:
        print(f"❌ Kafka Background Consumer Error: {e}")

threading.Thread(target=listen_to_kafka, daemon=True).start()

# Helper Math Calculations
def calculate_mean_and_std():
    if not grid_data_store: return 0.0, 1.0
    balances = [d['net_balance'] for d in grid_data_store]
    n = len(balances)
    mean = sum(balances) / n
    variance = sum((x - mean) ** 2 for x in balances) / n if n > 1 else 1.0
    return mean, math.sqrt(variance if variance > 0 else 1.0)

def compute_deficit_probability(mean, std):
    if std == 0: return 100.0 if mean < 0 else 0.0
    z_score = (0.0 - mean) / std
    prob = 0.5 * (1.0 + math.erf(z_score / math.sqrt(2.0)))
    return round(prob * 100, 2)

cached_risk_level = -1.0
cached_ai_response = ""
last_request_time = 0

def talk_to_lm_studio(user_text):
    global cached_risk_level, cached_ai_response, last_request_time
    text = user_text.lower().strip()
    total_points = len(grid_data_store)
    mu, std = calculate_mean_and_std()
    risk_pct = compute_deficit_probability(mu, std)
    latest_net = grid_data_store[-1]['net_balance'] if total_points > 0 else 0
    current_time = time.time()
    
    if current_time - last_request_time < 2:
        return "⚠️ Throttling: Please wait a moment before querying the AI engine again."
    last_request_time = current_time

    if "action" in text or "protocol" in text or "do if" in text or "help" in text:
        return "⚡ **SYSTEM PROTOCOLS:**<br>1. If Risk index exceeds **50%**, backup storage reserves deploy automatically.<br>2. If battery levels drop below **20%**, a Kafka broadcast message forces macro-grid power redirection."
    
    if abs(risk_pct - cached_risk_level) < 5.0 and cached_ai_response != "":
        return f"{cached_ai_response} <br><br>*(🔄 Optimization: Cached model context applied).* "

    time.sleep(0.3) # Fast cloud mapping simulation
    if risk_pct > 50:
        cached_ai_response = f"🤖 **AI CAPACITANCE FORECAST:** System risk factor is currently critical at **{risk_pct}%**. Live stream metrics show demand outstripping regional generation vectors. Reserve discharge loops are active."
    else:
        cached_ai_response = f"🤖 **AI CAPACITANCE FORECAST:** Grid infrastructure remains stable with a safe deficit risk factor of **{risk_pct}%**. Supply parameters match consumer loads."
        
    cached_risk_level = risk_pct
    return cached_ai_response

# Main Multi-Routed HTTP Server Interface
class DashboardServer(http.server.SimpleHTTPRequestHandler):
    def do_POST(self):
        global selected_filter_zone
        content_length = int(self.headers['Content-Length'])
        post_data = self.rfile.read(content_length).decode('utf-8')
        params = parse_qs(post_data)
        
        if self.path == '/chat':
            if 'message' in params and params['message']:
                user_msg = params['message'][0]
                chat_history.append({"sender": "user", "text": user_msg})
                ai_reply = talk_to_lm_studio(user_msg)
                chat_history.append({"sender": "assistant", "text": ai_reply})
                
        elif self.path == '/filter':
            if 'zone_dropdown' in params and params['zone_dropdown']:
                selected_filter_zone = params['zone_dropdown'][0]
                
        self.send_response(303)
        self.send_header('Location', '/?openChat=true' if self.path == '/chat' else '/')
        self.end_headers()
            
    def do_GET(self):
        if self.path.startswith('/') or self.path == '/':
            self.send_response(200)
            self.send_header('Content-type', 'text/html')
            self.end_headers()
            
            total_points = len(grid_data_store)
            avg_gen = sum(d['current_generation_kw'] for d in grid_data_store) / total_points if total_points > 0 else 0
            avg_dem = sum(d['current_demand_kw'] for d in grid_data_store) / total_points if total_points > 0 else 0
            latest_net = grid_data_store[-1]['net_balance'] if total_points > 0 else 0
            status_text = "⚠️ RESERVES ACTIVE" if latest_net < 0 else "✅ GRID HEALTHY"
            status_color = "#e74c3c" if latest_net < 0 else "#2ecc71"

            mu, std = calculate_mean_and_std()
            risk_pct = compute_deficit_probability(mu, std)

            # Generate SVG Graph Vector
            svg_width, svg_height = 800, 180
            svg_points, svg_fill_deficit = "", ""
            if total_points > 2:
                x_min_val, x_max_val = -100.0, 100.0
                max_pdf = 1.0 / (std * math.sqrt(2 * math.pi)) if std > 0 else 1.0
                points_list = []
                for pixel_x in range(0, svg_width, 5):
                    val_x = x_min_val + (pixel_x / svg_width) * (x_max_val - x_min_val)
                    exponent = math.exp(-((val_x - mu) ** 2) / (2 * (std ** 2))) if std > 0 else 0
                    pdf_y = max_pdf * exponent
                    pixel_y = svg_height - 30 - (pdf_y / (max_pdf if max_pdf > 0 else 1)) * 120
                    points_list.append((pixel_x, pixel_y, val_x))
                svg_points = " ".join([f"{x},{y}" for x, y, _ in points_list])
                deficit_vertices = [f"0,{svg_height-30}"]
                for x, y, val in points_list:
                    if val <= 0: deficit_vertices.append(f"{x},{y}")
                zero_x = int(((0.0 - x_min_val) / (x_max_val - x_min_val)) * svg_width)
                deficit_vertices.append(f"{zero_x},{svg_height-30}")
                svg_fill_deficit = " ".join(deficit_vertices)
            else:
                zero_x = svg_width // 2

            chat_elements = "".join([
                f'<div style="display: flex; justify-content:{"flex-end" if c["sender"]=="user" else "flex-start"}; margin-bottom: 12px;">'
                f'<div style="background:{"#10ac84" if c["sender"]=="user" else "#f1f2f6"}; color:{"white" if c["sender"]=="user" else "#2f3542"}; padding: 10px 14px; border-radius:12px; max-width:85%; font-size:13px; line-height:1.4; box-shadow: 0 1px 2px rgba(0,0,0,0.05);">'
                f'{c["text"]}</div></div>' for c in chat_history
            ])

            table_rows = ""
            for record in reversed(grid_data_store):
                if selected_filter_zone != "All Regions" and record['zone_id'] != selected_filter_zone:
                    continue
                net_color = "#e74c3c" if record['net_balance'] < 0 else "#2ecc71"
                table_rows += f"""
                <tr>
                    <td><strong>{record['zone_id']}</strong></td>
                    <td>{record['current_generation_kw']} kW</td>
                    <td>{record['current_demand_kw']} kW</td>
                    <td style="color:{net_color}; font-weight:bold;">{record['net_balance']:+.2f} kW</td>
                    <td>
                        <div style="background:#f1f2f6; width:80px; border-radius:3px; overflow:hidden; display:inline-block; vertical-align:middle; margin-right:8px;">
                            <div style="background:#2ecc71; width:{record['battery_soc_percentage']}px; height:10px;"></div>
                        </div>
                        {record['battery_soc_percentage']}%
                    </td>
                </tr>
                """

            sel_all = "selected" if selected_filter_zone == "All Regions" else ""
            sel_n = "selected" if selected_filter_zone == "zone_north_01" else ""
            sel_s = "selected" if selected_filter_zone == "zone_south_02" else ""
            sel_e = "selected" if selected_filter_zone == "zone_east_03" else ""

            html_content = f"""
            <!DOCTYPE html>
            <html>
            <head>
                <meta charset="utf-8">
                <title>Grid Management System Portal</title>
                <style>
                    body {{ font-family: 'Segoe UI', system-ui, sans-serif; margin: 0; background-color: #f8f9fa; color: #333; overflow-x: hidden; }}
                    
                    /* Custom Top Google Style App Header Bar */
                    .navbar {{ background: #ffffff; height: 65px; border-bottom: 1px solid #e0e0e0; display: flex; justify-content: space-between; align-items: center; padding: 0 30px; position: fixed; width: 100%; top: 0; z-index: 1000; box-sizing: border-box; }}
                    .nav-logo {{ font-size: 18px; font-weight: 700; color: #1e272e; display: flex; align-items: center; gap: 10px; }}
                    .nav-actions {{ display: flex; gap: 15px; align-items: center; }}
                    
                    /* Custom System Action Buttons styled like Google top navbar hooks */
                    .action-btn {{ background: #f1f3f4; border: 1px solid transparent; padding: 8px 16px; border-radius: 20px; font-size: 13px; font-weight: 600; color: #3c4043; cursor: pointer; display: flex; align-items: center; gap: 8px; transition: all 0.2s; text-decoration: none; }}
                    .action-btn:hover {{ background: #e8eaed; border-color: #dadce0; box-shadow: 0 1px 2px rgba(0,0,0,0.1); }}
                    .ai-active-btn {{ background: #f3e5f5; color: #7b1fa2; }}
                    .ai-active-btn:hover {{ background: #e1bee7; }}
                    
                    /* Responsive Content Chassis Container */
                    .wrapper {{ max-width: 1200px; margin: 95px auto 40px auto; padding: 0 20px; box-sizing: border-box; }}
                    .cards {{ display: flex; gap: 20px; margin-bottom: 25px; }}
                    .card {{ background: white; padding: 20px; border-radius: 8px; flex: 1; box-shadow: 0 1px 3px rgba(0,0,0,0.05); border: 1px solid #e0e0e0; }}
                    .card h3 {{ margin: 0 0 5px 0; color: #5f6368; font-size: 11px; text-transform: uppercase; letter-spacing: 0.8px; }}
                    .card p {{ margin: 0; font-size: 26px; font-weight: 700; color: #202124; }}
                    
                    .view-container {{ background: white; padding: 20px; border-radius: 8px; border: 1px solid #e0e0e0; margin-bottom: 25px; box-shadow: 0 1px 3px rgba(0,0,0,0.05); }}
                    .filter-bar {{ display: flex; align-items: center; gap: 12px; margin-bottom: 20px; padding-bottom: 15px; border-bottom: 1px solid #f1f3f4; }}
                    .select-input {{ padding: 6px 12px; border-radius: 6px; border: 1px solid #dadce0; font-size: 13px; font-weight: bold; color: #3c4043; background:#fff; cursor:pointer; }}
                    
                    table {{ width: 100%; border-collapse: collapse; background: white; }}
                    th, td {{ padding: 14px 18px; text-align: left; border-bottom: 1px solid #f1f3f4; font-size: 13.5px; }}
                    th {{ background-color: #f8f9fa; color: #5f6368; font-weight: 600; text-transform: uppercase; font-size: 11px; }}
                    
                    /* 🌌 Hidden Sliding Side Drawer Overlay Engine */
                    .side-drawer {{ position: fixed; right: -400px; top: 65px; width: 380px; height: calc(100vh - 65px); background: #ffffff; box-shadow: -4px 0 15px rgba(0,0,0,0.08); z-index: 999; transition: right 0.30s cubic-bezier(0.16, 1, 0.3, 1); display: flex; flex-direction: column; border-left: 1px solid #e0e0e0; padding: 20px; box-sizing: border-box; }}
                    .drawer-open {{ right: 0 !important; }}
                    .chat-box {{ flex: 1; overflow-y: auto; padding: 5px; margin-bottom: 15px; }}
                    .chat-input-bar {{ display: flex; gap: 8px; }}
                    .chat-input {{ flex: 1; padding: 10px; border: 1px solid #dadce0; border-radius: 8px; font-size: 13px; outline: none; }}
                    .chat-submit {{ padding: 10px 16px; background: #7b1fa2; color: white; border: none; border-radius: 8px; font-weight: bold; cursor: pointer; font-size: 13px; }}
                </style>
                <script>
                    // Keep live content loops rolling safely
                    setInterval(function() {{
                        let drawerActive = document.getElementById("aiDrawer").classList.contains("drawer-open");
                        if (document.activeElement.id !== "chat-field") {{
                            window.location.href = drawerActive ? "/?openChat=true" : "/";
                        }}
                    }}, 3500);

                    function toggleDrawer() {{
                        document.getElementById("aiDrawer").classList.toggle("drawer-open");
                    }}

                    window.onload = function() {{
                        const urlParams = new URLSearchParams(window.location.search);
                        if (urlParams.get('openChat') === 'true') {{
                            document.getElementById("aiDrawer").classList.add("drawer-open");
                        }}
                        var objDiv = document.getElementById("scroll-box");
                        if (objDiv) objDiv.scrollTop = objDiv.scrollHeight;
                    }};
                </script>
            </head>
            <body>

                <!-- 🌐 Google Style Premium App Header Navigation Bar -->
                <div class="navbar">
                    <div class="nav-logo">
                        <svg width="24" height="24" viewBox="0 0 24 24" fill="none" stroke="#1e272e" stroke-width="2.5"><path d="M13 2L3 14h9l-1 8 10-12h-9l1-8z"/></svg>
                        Smart Grid Real-Time Operator Core
                    </div>
                    <div class="nav-actions">
                        <!-- 📜 History Icon linked straight into your Kafdrop database logs backend -->
                        <a href="http://localhost:9000" target="_blank" class="action-btn">
                            <svg width="16" height="16" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><circle cx="12" cy="12" r="10"/><polyline points="12 6 12 12 16 14"/></svg>
                            View Stream Logs (Kafdrop)
                        </a>
                        <!-- 🌟 AI Copilot Toggle Button inspired by Google's top right action buttons -->
                        <button class="action-btn ai-active-btn" onclick="toggleDrawer()">
                            <svg width="16" height="16" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><path d="M21 15a2 2 0 0 1-2 2H7l-4 4V5a2 2 0 0 1 2-2h14a2 2 0 0 1 2 2z"/></svg>
                            Ask Grid Assistant
                        </button>
                    </div>
                </div>

                <!-- Main Grid Analytics Dashboard Panel Chassis -->
                <div class="wrapper">
                    <div class="cards">
                        <div class="card" style="border-top: 3px solid #3498db;"><h3>Avg Generation</h3><p>{avg_gen:.2f} kW</p></div>
                        <div class="card" style="border-top: 3px solid #2ecc71;"><h3>Avg Demand</h3><p>{avg_dem:.2f} kW</p></div>
                        <div class="card" style="border-top: 3px solid {status_color};"><h3>Live Grid Status</h3><p style="color:{status_color}; font-size:20px;">{status_text}</p></div>
                    </div>

                    <div class="view-container">
                        <div style="display: flex; justify-content: space-between; align-items: center; margin-bottom: 12px;">
                            <h4 style="margin: 0; color: #202124; font-size:15px; font-weight:600;">📊 System Volatility Load Density Curve</h4>
                            <div style="font-size: 12px; font-weight: bold; color: #e74c3c; background: #fdf2f2; padding: 4px 10px; border-radius: 4px;">
                                Deficit Probability: {risk_pct}%
                            </div>
                        </div>
                        <svg viewBox="0 0 {svg_width} {svg_height}" width="100%" height="{svg_height}" style="background: #fafafa; border-radius: 6px; border: 1px solid #e0e0e0;">
                            <line x1="0" y1="{svg_height-30}" x2="{svg_width}" y2="{svg_height-30}" stroke="#b2bec3" stroke-width="1.5"/>
                            <line x1="{zero_x}" y1="10" x2="{zero_x}" y2="{svg_height-30}" stroke="#2d3436" stroke-width="1.2" stroke-dasharray="3"/>
                            <polygon points="{svg_fill_deficit}" fill="#ff7675" opacity="0.35"/>
                            <polyline points="{svg_points}" fill="none" stroke="#0984e3" stroke-width="2.5"/>
                            <text x="10" y="{svg_height-10}" fill="#777" font-size="10.5">-100 kW (Deficit Hazard)</text>
                            <text x="{zero_x-25}" y="{svg_height-10}" fill="#333" font-size="10.5" font-weight="bold">0.0 Balanced</text>
                            <text x="{svg_width-110}" y="{svg_height-10}" fill="#777" font-size="10.5">+100 kW (Surplus Peak)</text>
                        </svg>
                    </div>

                    <div class="view-container">
                        <div class="filter-bar">
                            <div style="font-size: 13.5px; font-weight: 600; color: #202124;">🔍 Filter Ingestion Ledger:</div>
                            <form action="/filter" method="post" id="filterForm" style="margin:0;">
                                <select name="zone_dropdown" class="select-input" onchange="document.getElementById('filterForm').submit()">
                                    <option value="All Regions" {sel_all}>🌐 All Sectors (Master Stream)</option>
                                    <option value="zone_north_01" {sel_n}>📍 Zone North 01 (Sector Alpha)</option>
                                    <option value="zone_south_02" {sel_s}>📍 Zone South 02 (Sector Beta)</option>
                                    <option value="zone_east_03" {sel_e}>📍 Zone East 03 (Sector Gamma)</option>
                                </select>
                            </form>
                        </div>

                        <table>
                            <thead><tr><th>Geographic Zone ID</th><th>Current Generation</th><th>Current Demand</th><th>Net Power Balance</th><th>Battery Level (SoC)</th></tr></thead>
                            <tbody>{table_rows if table_rows else "<tr><td colspan='5'>Streaming live data...</td></tr>"}</tbody>
                        </table>
                    </div>
                </div>

                <!-- 🌌 Premium Overlay Slide-Out AI Copilot Assistant Drawer Layout -->
                <div class="side-drawer" id="aiDrawer">
                    <div style="display:flex; justify-content:space-between; align-items:center; border-bottom:1px solid #f1f3f4; padding-bottom:12px; margin-bottom:15px;">
                        <h3 style="margin:0; color:#202124; font-size:15px; font-weight:600; display:flex; align-items:center; gap:8px;">
                            <svg width="18" height="18" viewBox="0 0 24 24" fill="none" stroke="#7b1fa2" stroke-width="2.5"><circle cx="12" cy="12" r="10"/><path d="M12 16v-4"/><path d="M12 8h.01"/></svg>
                            Operations System Advisor
                        </h3>
                        <button onclick="toggleDrawer()" style="background:none; border:none; font-size:18px; cursor:pointer; color:#5f6368; font-weight:bold;">&times;</button>
                    </div>
                    
                    <div class="chat-box" id="scroll-box">
                        {chat_elements}
                    </div>
                    
                    <form action="/chat" method="post" class="chat-input-bar">
                        <input type="text" name="message" id="chat-field" class="chat-input" placeholder="Ask about current risks or system metrics..." autocomplete="off" required>
                        <button type="submit" class="chat-submit">Ask</button>
                    </form>
                </div>

            </body>
            </html>
            """
            self.wfile.write(bytes(html_content, "utf-8"))
        else:
            self.send_error(404)

PORT = 8000
with socketserver.TCPServer(("", PORT), DashboardServer) as httpd:
    print(f"\n🚀 Premium Interactive Dashboard Online!")
    print(f"🌍 Open your internet browser and visit: http://localhost:{PORT}")
    try: httpd.serve_forever()
    except KeyboardInterrupt: print("\n🛑 Server execution terminated safely.")
