import io

data = '{"name": "John"}'
data_bytes = io.BytesIO(data.encode('utf-8'))
print("a")
print(data_bytes.getvalue())
