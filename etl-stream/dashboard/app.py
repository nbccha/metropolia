import asyncio
from h2o_wave import Q, ui, app, main
from db import get_row_count

# Background loop hanya membutuhkan objek page
async def update_stream(page):
    while True:
        await asyncio.sleep(2)
        total_data, status = get_row_count()

        badge_caption = "🟢 Database Terhubung & Aktif" if status == "Connected" else f"🔴 Gagal Konek: {status}"

        page['count_card'] = ui.tall_stats_card(
            box='1 2 6 3',
            items=[
                ui.stat(
                    label='Total Data di Database',
                    value=f"{total_data:,}",
                    caption=badge_caption
                )
            ]
        )
        await page.save()

@app('/')
async def serve(q: Q):
    if not q.client.initialized:
        q.page['meta'] = ui.meta_card(box='', title='Realtime Database Monitor')
        
        q.page['header'] = ui.header_card(
            box='1 1 6 1',
            title='Realtime Database Monitor',
            subtitle='Mengecek koneksi database PostgreSQL & stream count'
        )

        total_data, status = get_row_count()
        badge_caption = "🟢 Database Terhubung & Aktif" if status == "Connected" else f"🔴 Gagal Konek: {status}"
        
        q.page['count_card'] = ui.tall_stats_card(
            box='1 2 6 3',
            items=[
                ui.stat(
                    label='Total Data di Database',
                    value=f"{total_data:,}",
                    caption=badge_caption
                )
            ]
        )
        
        await q.page.save()
        q.client.initialized = True

        # Jalankan loop update di background asyncio menggunakan q.page
        asyncio.create_task(update_stream(q.page))