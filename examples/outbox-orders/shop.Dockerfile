FROM ruby:4.0-bookworm
WORKDIR /shop
COPY Gemfile Gemfile.lock ./
RUN bundle install
COPY *.rb ./
