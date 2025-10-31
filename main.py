import json
import os
import time
import uuid

from fastapi import Depends, FastAPI, Header, HTTPException, Request
from pydantic import BaseModel
from redis.asyncio import Redis
from tenacity import retry, stop_after_attempt, wait_exponential

app = FastAPI()

# Глобальный Redis для middleware (инициализируем в startup)
app.state.redis_global = None


@app.on_event('startup')
async def startup():
    app.state.redis_global = Redis.from_url(
        os.getenv('REDIS_URL', 'redis://localhost:6379/0'),
        encoding='utf-8',
        decode_responses=True,
    )
    users_list = [user.model_dump() for user in fake_db.values()]
    await app.state.redis_global.set(
        'users:all',
        json.dumps(users_list),
        ex=600,  # TTL 10 минут
    )
    print('Кэш прогрет при запуске приложения')


@app.on_event('shutdown')
async def shutdown():
    await app.state.redis_global.close()


# Middleware для rate limiting
@app.middleware('http')
async def rate_limit_middleware(request: Request, call_next):
    client_ip = request.client.host  # IP клиента (для локального: 127.0.0.1)
    key = f'rate_limit:{client_ip}'
    redis = app.state.redis_global

    now = int(time.time())
    window = 60  # Окно: 1 минута
    limit = 5  # Лимит запросов

    try:
        # Получаем timestamps через pipeline (эффективно: один раундтрип)
        pipe = redis.pipeline()
        pipe.lrange(key, 0, -1)  # список всех timestamps
        pipe.expire(
            key, window
        )  # обновляем TTL, чтобы ключ сам умер через window
        results = await pipe.execute()
        timestamps = results[0] or []  # строки секунд

        # Берём только те таймстемпы, что попали в текущий интервал
        recent = [int(ts) for ts in timestamps if int(ts) > now - window]

        # Если заявок за окно больше лимита — рвём с 429
        if len(recent) >= limit:
            raise HTTPException(
                status_code=429,
                detail='Превышен лимит запросов. Подождите минуту.',
            )

        # Записываем текущий запрос
        await redis.rpush(key, now)
        # Храним только последние `limit` значений
        await redis.ltrim(key, 0, limit - 1)

        print(f'Rate limit OK для {client_ip}: {len(recent) + 1}/{limit}')

    except HTTPException:
        # Это наш "нормальный" случай превышения лимита — просто пробрасываем
        raise

    except Exception as e:
        # Тут любая сетевая/redis ошибка. Мы не режем юзера, просто логируем.
        # Пример: Redis упал, коннект не установился и т.д.
        import traceback

        print(
            'Ошибка в rate limiting (продолжаем без лимита): '
            f'{e}\n{traceback.format_exc()}'
        )

    # Если лимит не превышен, либо Redis умер и мы решили пропустить —
    # вызываем следующий слой/эндпоинт.
    response = await call_next(request)
    return response


# Dependency для Redis (из Урока 2)
async def get_redis() -> Redis:
    redis_url = os.getenv('REDIS_URL', 'redis://localhost:6379/0')
    redis = Redis.from_url(redis_url, encoding='utf-8', decode_responses=True)
    try:
        yield redis
    finally:
        await redis.close()


class User(BaseModel):
    id: int
    name: str
    age: int


# Симуляция БД
fake_db = {
    1: User(id=1, name='Alice', age=30),
    2: User(id=2, name='Bob', age=25),
}


@app.get('/users/{user_id}')
async def get_user(user_id: int, redis: Redis = Depends(get_redis)):
    cache_key = f'user:{user_id}'

    try:
        cached = await redis.get(cache_key)
        if cached:
            print('Cache HIT')
            await redis.incr('stats:hits')
            return json.loads(cached)
    except Exception as e:  # ConnectionError, TimeoutError
        print(f'Ошибка кэша: {e}. Fallback в БД.')
        cached = None

    # Fallback: Всегда идем в БД при miss или ошибке
    time.sleep(0.5)
    user = fake_db.get(user_id)
    if not user:
        raise HTTPException(404, 'Пользователь не найден')

    user_dict = user.model_dump()
    if cached is None:  # Только если не было ошибки, кэшируем
        try:
            await redis.incr('stats:misses')
            await redis.set(cache_key, json.dumps(user_dict), ex=300)
            print('Cache MISS и сохранено')
        except Exception as e:
            print(f'Не удалось сохранить в кэш: {e}')

    return user_dict


# Новый: PUT для обновления пользователя с инвалидацией кэша
@app.put('/users/{user_id}')
async def update_user(
    user_id: int, user_data: User, redis: Redis = Depends(get_redis)
):
    # Валидация ID
    if user_id != user_data.id:
        raise HTTPException(
            status_code=400, detail='ID в пути и теле не совпадают'
        )

    # Обновляем "БД"
    fake_db[user_id] = user_data

    # Инвалидируем кэш для конкретного пользователя
    cache_key = f'user:{user_id}'
    deleted = await redis.delete(cache_key)
    if deleted:
        print(f'Кэш инвалидирован для {cache_key}')
    else:
        print(f'Кэш не найден для {cache_key} (уже истек или не было)')

    # Опционально: Инвалидируем общий список пользователей
    await redis.delete('users:all')
    print('Общий кэш списка инвалидирован')

    await redis.publish('cache_invalidate:user', f'{user_id}')

    return {'message': 'Пользователь обновлен', 'user': user_data.model_dump()}


# Для генерации уникального session_id


@app.post('/login')
async def login(username: str, redis: Redis = Depends(get_redis)):
    # Симуляция проверки (в реальности — БД или JWT)
    if username not in ['alice', 'bob']:
        raise HTTPException(status_code=401, detail='Неверный логин')

    # Генерируем session_id
    session_id = str(uuid.uuid4())
    session_data = {
        'username': username,
        'logged_in': True,
        'timestamp': time.time(),
    }

    # Сохраняем в Redis
    await redis.set(f'session:{session_id}', json.dumps(session_data), ex=3600)
    print(f'Сессия создана: {session_id}')

    return {'session_id': session_id, 'message': 'Логин успешен'}


# Защищенный эндпоинт (пример: требует сессию)


async def get_current_session(
    authorization: str = Header(None), redis: Redis = Depends(get_redis)
):
    if not authorization or not authorization.startswith('Bearer '):
        raise HTTPException(status_code=401, detail='Требуется токен сессии')

    session_id = authorization[7:]  # Убираем "Bearer "
    cached = await redis.get(f'session:{session_id}')
    if not cached:
        raise HTTPException(
            status_code=401, detail='Сессия истекла или недействительна'
        )

    return json.loads(cached)


@app.get('/profile')
async def get_profile(session: dict = Depends(get_current_session)):
    return {'message': f'Добро пожаловать, {session["username"]}!'}


@retry(
    wait=wait_exponential(multiplier=1, min=1, max=10),
    stop=stop_after_attempt(3),
)
async def safe_get_redis(redis: Redis, key: str):
    return await redis.get(key)
