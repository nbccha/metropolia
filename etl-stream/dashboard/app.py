import asyncio
import folium
from h2o_wave import Q, ui, app, main, data as wave_data
from db import fetch_dashboard_data

def build_map_html(df_points):
    # Peta Leaflet / Esri Canvas
    m = folium.Map(
        location=[38.5, -96.5],
        zoom_start=4,
        tiles='https://server.arcgisonline.com/ArcGIS/rest/services/Canvas/World_Light_Gray_Base/MapServer/tile/{z}/{y}/{x}',
        attr='Esri Light Gray',
        zoom_control=True
    )
    severity_colors = {1.0: '#38bdf8', 2.0: '#10b981', 3.0: '#f59e0b', 4.0: '#ef4444'}

    if not df_points.empty:
        for _, row in df_points.iterrows():
            c = severity_colors.get(float(row.get('severity', 4)), '#ef4444')
            folium.CircleMarker(
                location=[row['start_lat'], row['start_lng']],
                radius=4,
                popup=f"<b>{row.get('city', '')}, {row.get('state', '')}</b><br>Severity: {row.get('severity', '')}",
                color=c,
                fill=True,
                fill_color=c,
                fill_opacity=0.85,
                weight=1
            ).add_to(m)

    return m.get_root().render()

def create_kpi_card(box_zone, title, val, subtext, bg_color, text_color='#ffffff'):
    html_content = f"""
    <div style="background-color: {bg_color}; color: {text_color}; border-radius: 12px; padding: 14px 18px; box-shadow: 0 4px 6px -1px rgba(0,0,0,0.05); height: 100%; box-sizing: border-box; display: flex; flex-direction: column; justify-content: center;">
        <div style="font-size: 11px; font-weight: 600; text-transform: uppercase; letter-spacing: 0.5px; opacity: 0.85;">{title}</div>
        <div style="font-size: 22px; font-weight: 700; margin: 4px 0; white-space: nowrap; overflow: hidden; text-overflow: ellipsis;">{val}</div>
        <div style="font-size: 12px; opacity: 0.95; font-weight: 500;">{subtext}</div>
    </div>
    """
    return ui.markup_card(box=box_zone, title='', content=html_content)

async def update_kpis_and_charts(page):
    db_data = await asyncio.to_thread(fetch_dashboard_data)

    # 1. Total Accidents
    total_val = f"{db_data['total']:,}"
    page['kpi1'] = ui.markup_card(
        box='kpi1',
        title='',
        content=f"""
        <div style="background: #ffffff; color: #1e293b; border-radius: 12px; padding: 14px 18px; border: 2px solid #ec4899; box-shadow: 0 4px 6px -1px rgba(0,0,0,0.05); height: 100%; box-sizing: border-box; display: flex; flex-direction: column; justify-content: center;">
            <div style="font-size: 11px; font-weight: 600; color: #64748b;">TOTAL ACCIDENTS</div>
            <div style="font-size: 24px; font-weight: 800; margin: 4px 0; color: #0f172a;">{total_val}</div>
            <div style="font-size: 12px; color: #10b981; font-weight: 600;">▲ Live Streaming</div>
        </div>
        """
    )

    # 2. CITY WITH HIGHEST AVG SEVERITY
    high_city, high_sev = db_data['highest_city']
    page['kpi2'] = create_kpi_card(
        'kpi2',
        'CITY WITH HIGHEST AVG SEVERITY',
        f"{high_city} ({high_sev})",
        f"Skor Rata-rata: {high_sev} / 4.0",
        '#1e3a8a'
    )

    # 3. CITY WITH LOWEST AVG SEVERITY
    low_city, low_sev = db_data['lowest_city']
    page['kpi3'] = create_kpi_card(
        'kpi3',
        'CITY WITH LOWEST AVG SEVERITY',
        f"{low_city} ({low_sev})",
        f"Skor Rata-rata: {low_sev} / 4.0",
        '#0284c7'
    )

    # 4. MOST VULNERABLE INFRA
    infra_name, infra_tot = db_data['unsafe_infra']
    page['kpi4'] = create_kpi_card(
        'kpi4',
        'MOST VULNERABLE INFRASTRUCTURE',
        str(infra_name),
        f"Total: {infra_tot:,} insiden",
        '#059669'
    )

    # Update Chart Top States
    page['chart_top_states'] = ui.plot_card(
        box='chart',
        title='Top 5 Affected States',
        data=wave_data(fields='state total', rows=db_data['top_states']),
        plot=ui.plot([
            ui.mark(type='interval', x='=state', y='=total', color='#0284c7')
        ])
    )

    await page.save()
    return db_data

async def background_refresher(page):
    tick = 0
    while True:
        try:
            # Perbarui KPI & grafik setiap 3 detik
            db_data = await update_kpis_and_charts(page)
            tick += 1

            # Perbarui peta setiap 5 siklus (sekitar 15 detik sekali)
            if tick >= 5:
                map_html = build_map_html(db_data['map_data'])
                page['accident_map'].content = map_html
                await page.save()
                tick = 0
        except Exception as e:
            print(f"Error background update: {e}")
        await asyncio.sleep(3)

@app('/')
async def serve(q: Q):
    if not q.client.initialized:
        q.page['meta'] = ui.meta_card(
            box='',
            title='US Accidents Realtime Dashboard',
            theme='light',
            layouts=[
                ui.layout(
                    breakpoint='xs',
                    zones=[
                        ui.zone('header'),
                        ui.zone('filters'),
                        ui.zone('kpis', direction=ui.ZoneDirection.ROW, size='90px', zones=[
                            ui.zone('kpi1', size='25%'),
                            ui.zone('kpi2', size='25%'),
                            ui.zone('kpi3', size='25%'),
                            ui.zone('kpi4', size='25%'),
                        ]),
                        ui.zone('content', direction=ui.ZoneDirection.ROW, size='calc(100vh - 240px)', zones=[
                            ui.zone('map', size='62%'),
                            ui.zone('chart', size='38%'),
                        ])
                    ]
                )
            ]
        )

        q.page['header'] = ui.header_card(
            box='header',
            title='US ACCIDENTS ANALYTICS',
            subtitle='Real-time Data Streaming Platform',
            icon='Car'
        )

        q.page['filters'] = ui.form_card(
            box='filters',
            items=[
                ui.inline(items=[
                    ui.dropdown(name='f_source', placeholder='Source: All Streams', width='24%', choices=[ui.choice('all', 'All Sources')]),
                    ui.dropdown(name='f_sev', placeholder='Severity: Any', width='24%', choices=[ui.choice('1', 'Severity 1'), ui.choice('4', 'Severity 4')]),
                    ui.dropdown(name='f_weather', placeholder='Weather Condition', width='24%', choices=[ui.choice('clear', 'Clear'), ui.choice('rain', 'Rain')]),
                    ui.textbox(name='f_search', placeholder='Search State / City...', width='25%')
                ])
            ]
        )

        # 1. Ambil data awal sekali untuk seluruh komponen
        initial_data = await asyncio.to_thread(fetch_dashboard_data)

        # 2. Render PETA HANYA SEKALI di awal agar TIDAK BERKEDIP & TIDAK RESET ZOOM
        map_html = build_map_html(initial_data['map_data'])
        q.page['accident_map'] = ui.frame_card(
            box='map',
            title='Geospatial Hotspots (Realtime Incident Points)',
            content=map_html
        )

        # 3. Render KPI & Chart awal
        await update_kpis_and_charts(q.page)
        q.client.initialized = True

        # 4. Jalankan background loop khusus KPI & Bar Chart
        asyncio.create_task(background_refresher(q.page))