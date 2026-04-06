import requests

url = 'https://example.com'
response = requests.get(url)

# Save the content to a local file in binary write mode ('wb')
with open('filename.zip', 'wb') as f:
    f.write(response.content)
