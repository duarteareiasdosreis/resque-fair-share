require_relative 'lib/resque/fair_share/version'

Gem::Specification.new do |spec|
  spec.name = 'resque-fair-share'
  spec.version = Resque::FairShare::VERSION
  spec.authors = ['Duarte Reis']
  spec.email = ['duarte.reis@zendesk.com']

  spec.summary = 'Account-level queue fairness for Resque'
  spec.description = 'A Resque plugin that implements weighted fair-share scheduling at the worker level. ' \
                     'Instead of FIFO processing, workers rotate through accounts proportionally so that ' \
                     "high-volume accounts don't starve smaller ones."
  spec.homepage = 'https://github.com/duarteareiasdosreis/resque-fair-share'
  spec.license = 'MIT'
  spec.required_ruby_version = '>= 3.1.0'

  spec.metadata['homepage_uri'] = spec.homepage
  spec.metadata['source_code_uri'] = spec.homepage
  spec.metadata['changelog_uri'] = "#{spec.homepage}/blob/main/CHANGELOG.md"
  spec.metadata['rubygems_mfa_required'] = 'true'

  spec.files = Dir['lib/**/*', 'lua/**/*', 'LICENSE', 'README.md', 'CHANGELOG.md']
  spec.require_paths = ['lib']

  spec.add_dependency 'redis', '>= 4.0'
  spec.add_dependency 'resque', '>= 2.0'
end
